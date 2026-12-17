#![cfg(feature = "media")]

use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use image::{DynamicImage, GenericImageView, ImageBuffer, ImageFormat, Rgb};
use se_memory_core::config::AppConfig;
use se_memory_core::db::{self, DbPool};
use se_memory_core::hooks::{HookEngine, HookEvent, HookPhase, HookRegistration, InternalHandler};
use se_memory_core::ingest::{HookError, Ingestor, NormalizedEvent};
use se_memory_core::media::{
    AttachmentStored, MediaError, MediaLimits, MediaOutcome, MediaProcessor, register_media_hook,
};
use se_memory_core::new_ulid;
use se_memory_core::repo::{FileRecord, Repository, Source};
use serde_json::json;
use sha2::{Digest, Sha256};
use tracing_subscriber::fmt::MakeWriter;

struct TestEnv {
    dir: PathBuf,
    pool: DbPool,
    files_dir: PathBuf,
}

impl TestEnv {
    async fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "se-memory-media-{label}-{}-{}",
            std::process::id(),
            new_ulid().to_lowercase()
        ));
        let files_dir = dir.join("data/files");
        std::fs::create_dir_all(&files_dir).expect("create test files dir");
        let mut config = AppConfig::default();
        config.db.driver = "sqlite".into();
        config.db.sqlite.path = dir.join("test.db").to_string_lossy().into_owned();
        let pool = db::init(
            &config,
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
        )
        .await
        .expect("initialize test database");
        let env = Self {
            dir,
            pool,
            files_dir,
        };
        env.add_source().await;
        env
    }

    async fn add_source(&self) {
        let now = "2026-12-17T00:00:00Z".to_owned();
        Repository::new(&self.pool)
            .upsert_source(&Source {
                source_id: "media-source".into(),
                source_type: "test".into(),
                external_id: None,
                display_name: None,
                avatar_sha256: None,
                config: None,
                created_at: now.clone(),
                updated_at: now,
            })
            .await
            .unwrap();
    }

    async fn seed_bytes(
        &self,
        bytes: &[u8],
        claimed_mime: &str,
    ) -> (String, String, AttachmentStored) {
        let sha256 = hex::encode(Sha256::digest(bytes));
        let relative = format!("{}/{}/{}.bin", &sha256[0..2], &sha256[2..4], sha256);
        let absolute = self.files_dir.join(&relative);
        std::fs::create_dir_all(absolute.parent().unwrap()).unwrap();
        std::fs::write(&absolute, bytes).unwrap();
        let inserted = Repository::new(&self.pool)
            .insert_file(&FileRecord {
                sha256: sha256.clone(),
                disk_path: relative.clone(),
                thumb_path: None,
                mime_type: claimed_mime.into(),
                size_bytes: bytes.len() as i64,
                width: None,
                height: None,
                duration_ms: None,
                created_at: "2026-12-17T00:00:00Z".into(),
            })
            .await
            .unwrap();
        assert!(inserted, "test file row must be inserted");
        let attachment = AttachmentStored {
            attachment_id: format!("att-{sha256}"),
            event_id: "$media-event".into(),
            sha256: sha256.clone(),
            disk_path: relative.clone(),
            mime: Some(claimed_mime.into()),
        };
        (sha256, relative, attachment)
    }
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn encoded_image(format: ImageFormat, width: u32, height: u32) -> Vec<u8> {
    let image: ImageBuffer<Rgb<u8>, Vec<u8>> = ImageBuffer::from_fn(width, height, |x, y| {
        Rgb([
            ((x * 7) % 256) as u8,
            ((y * 11) % 256) as u8,
            ((x + y * 3) % 256) as u8,
        ])
    });
    let mut cursor = Cursor::new(Vec::new());
    DynamicImage::ImageRgb8(image)
        .write_to(&mut cursor, format)
        .unwrap();
    cursor.into_inner()
}

fn jpeg_with_orientation_6(jpeg: &[u8]) -> Vec<u8> {
    let field = exif::Field {
        tag: exif::Tag::Orientation,
        ifd_num: exif::In::PRIMARY,
        value: exif::Value::Short(vec![6]),
    };
    let mut writer = exif::experimental::Writer::new();
    writer.push_field(&field);
    let mut tiff = Cursor::new(Vec::new());
    writer.write(&mut tiff, false).unwrap();
    let mut payload = b"Exif\0\0".to_vec();
    payload.extend_from_slice(&tiff.into_inner());
    let mut result = Vec::new();
    result.extend_from_slice(&jpeg[..2]);
    result.extend_from_slice(&[0xFF, 0xE1]);
    result.extend_from_slice(&u16::try_from(payload.len() + 2).unwrap().to_be_bytes());
    result.extend_from_slice(&payload);
    result.extend_from_slice(&jpeg[2..]);
    result
}

fn wav_bytes(byte_rate: u32, data_size: u32) -> Vec<u8> {
    let mut bytes = b"RIFF".to_vec();
    bytes.extend_from_slice(&(36 + data_size).to_le_bytes());
    bytes.extend_from_slice(b"WAVE");
    bytes.extend_from_slice(b"fmt ");
    bytes.extend_from_slice(&16u32.to_le_bytes());
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&8_000u32.to_le_bytes());
    bytes.extend_from_slice(&byte_rate.to_le_bytes());
    bytes.extend_from_slice(&2u16.to_le_bytes());
    bytes.extend_from_slice(&16u16.to_le_bytes());
    bytes.extend_from_slice(b"data");
    bytes.extend_from_slice(&data_size.to_le_bytes());
    bytes.resize(bytes.len() + data_size as usize, 0);
    bytes
}

async fn file_row(env: &TestEnv, sha256: &str) -> FileRecord {
    Repository::new(&env.pool)
        .get_file(sha256)
        .await
        .unwrap()
        .expect("files row must exist")
}

async fn wait_for_thumb(env: &TestEnv, sha256: &str) -> FileRecord {
    for _ in 0..200 {
        let record = file_row(env, sha256).await;
        if record.thumb_path.is_some() {
            return record;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for background media processing");
}

#[tokio::test]
async fn png_and_jpeg_fixtures_create_webp_thumb_and_reprocessing_is_noop() {
    let env = TestEnv::new("images").await;
    let png_bytes = encoded_image(ImageFormat::Png, 640, 320);
    // Wrong claimed MIME is replaced by content detection (image/png).
    let (png_sha, png_relative, png_attachment) = env.seed_bytes(&png_bytes, "image/jpeg").await;
    let processor = MediaProcessor::new(env.pool.clone(), &env.files_dir);
    assert_eq!(processor.limits(), &MediaLimits::default());

    let outcome = processor
        .process_attachment(&png_attachment)
        .await
        .expect("png processed");
    let MediaOutcome::Processed(metadata) = outcome else {
        panic!("first processing must report Processed");
    };
    assert_eq!(metadata.mime_type, "image/png");
    assert_eq!(metadata.width, Some(640));
    assert_eq!(metadata.height, Some(320));
    assert_eq!(metadata.duration_ms, None);
    let expected_thumb = format!(
        "{}/{}/{}.thumb.webp",
        &png_sha[0..2],
        &png_sha[2..4],
        png_sha
    );
    assert_eq!(
        metadata.thumb_path.as_deref(),
        Some(expected_thumb.as_str())
    );

    let thumb_absolute = env.files_dir.join(&expected_thumb);
    assert!(thumb_absolute.is_file());
    let thumb_bytes = std::fs::read(&thumb_absolute).unwrap();
    assert_eq!(
        image::guess_format(&thumb_bytes).unwrap(),
        ImageFormat::WebP
    );
    let thumb = image::load_from_memory(&thumb_bytes).unwrap();
    assert_eq!(thumb.dimensions(), (320, 160));
    assert_eq!(
        std::fs::read(env.files_dir.join(&png_relative)).unwrap(),
        png_bytes
    );

    let record = file_row(&env, &png_sha).await;
    assert_eq!(record.thumb_path.as_deref(), Some(expected_thumb.as_str()));
    assert_eq!(record.width, Some(640));
    assert_eq!(record.height, Some(320));
    assert_eq!(record.mime_type, "image/png");
    assert_eq!(record.disk_path, png_relative);
    assert_eq!(record.size_bytes, png_bytes.len() as i64);

    // Repeated processing is a strict no-op: same outcome, row and thumb bytes.
    let repeated = processor
        .process_attachment(&png_attachment)
        .await
        .expect("repeat succeeds");
    assert_eq!(repeated, MediaOutcome::AlreadyProcessed);
    assert_eq!(file_row(&env, &png_sha).await, record);
    assert_eq!(std::fs::read(&thumb_absolute).unwrap(), thumb_bytes);

    // JPEG fixture (smaller than thumbnail bound: no upscale) and width/height.
    let jpeg_bytes = encoded_image(ImageFormat::Jpeg, 48, 32);
    let (jpeg_sha, _, jpeg_attachment) = env
        .seed_bytes(&jpeg_bytes, "application/octet-stream")
        .await;
    let outcome = processor
        .process_attachment(&jpeg_attachment)
        .await
        .expect("jpeg processed");
    let MediaOutcome::Processed(jpeg_meta) = outcome else {
        panic!("jpeg must be processed");
    };
    assert_eq!(jpeg_meta.mime_type, "image/jpeg");
    assert_eq!(jpeg_meta.width, Some(48));
    assert_eq!(jpeg_meta.height, Some(32));
    let jpeg_thumb_path = jpeg_meta.thumb_path.unwrap();
    assert_eq!(
        jpeg_thumb_path,
        format!(
            "{}/{}/{}.thumb.webp",
            &jpeg_sha[0..2],
            &jpeg_sha[2..4],
            jpeg_sha
        )
    );
    let jpeg_thumb = image::open(env.files_dir.join(&jpeg_thumb_path)).unwrap();
    assert_eq!(jpeg_thumb.dimensions(), (48, 32));
    assert_eq!(
        processor
            .process_attachment(&jpeg_attachment)
            .await
            .unwrap(),
        MediaOutcome::AlreadyProcessed
    );
}

#[tokio::test]
async fn missing_thumbnail_file_is_restored_on_reprocessing() {
    let env = TestEnv::new("heal-thumb").await;
    let bytes = encoded_image(ImageFormat::Png, 40, 20);
    let (sha, _, attachment) = env.seed_bytes(&bytes, "image/png").await;
    let processor = MediaProcessor::new(env.pool.clone(), &env.files_dir);
    let MediaOutcome::Processed(meta) = processor.process_attachment(&attachment).await.unwrap()
    else {
        panic!("first run must process");
    };
    let thumb_path = env.files_dir.join(meta.thumb_path.unwrap());
    std::fs::remove_file(&thumb_path).unwrap();
    assert!(!thumb_path.exists());

    let restored = processor.process_attachment(&attachment).await.unwrap();
    assert!(matches!(restored, MediaOutcome::Processed(_)));
    assert!(thumb_path.is_file());
    let record = file_row(&env, &sha).await;
    assert_eq!(record.width, Some(40));
    assert_eq!(record.height, Some(20));
}

#[tokio::test]
async fn exif_orientation_rotates_thumbnail_and_stored_dimensions() {
    let env = TestEnv::new("orientation").await;
    let jpeg = jpeg_with_orientation_6(&encoded_image(ImageFormat::Jpeg, 40, 20));
    let (sha, _, attachment) = env.seed_bytes(&jpeg, "image/jpeg").await;
    let processor = MediaProcessor::new(env.pool.clone(), &env.files_dir);
    let MediaOutcome::Processed(meta) = processor.process_attachment(&attachment).await.unwrap()
    else {
        panic!("oriented jpeg must be processed");
    };
    assert_eq!(meta.width, Some(20));
    assert_eq!(meta.height, Some(40));
    let record = file_row(&env, &sha).await;
    assert_eq!((record.width, record.height), (Some(20), Some(40)));
    let thumb = image::open(env.files_dir.join(meta.thumb_path.unwrap())).unwrap();
    assert_eq!(thumb.dimensions(), (20, 40));
}

#[tokio::test]
async fn audio_wav_and_video_mp4_get_verified_mime_and_best_effort_metadata() {
    let env = TestEnv::new("av").await;
    let processor = MediaProcessor::new(env.pool.clone(), &env.files_dir);

    let wav = wav_bytes(16_000, 16_000);
    let (wav_sha, _, wav_attachment) = env.seed_bytes(&wav, "application/octet-stream").await;
    let MediaOutcome::Processed(wav_meta) = processor
        .process_attachment(&wav_attachment)
        .await
        .expect("wav processed")
    else {
        panic!("wav must be processed");
    };
    assert_eq!(wav_meta.mime_type, "audio/wav");
    assert_eq!(wav_meta.width, None);
    assert_eq!(wav_meta.height, None);
    assert_eq!(wav_meta.duration_ms, Some(1_000));
    assert_eq!(wav_meta.thumb_path, None);
    assert_eq!(
        processor.process_attachment(&wav_attachment).await.unwrap(),
        MediaOutcome::AlreadyProcessed
    );
    let record = file_row(&env, &wav_sha).await;
    assert_eq!(record.mime_type, "audio/wav");
    assert_eq!(record.duration_ms, Some(1_000));
    assert_eq!(record.thumb_path, None);

    let mut mp4 = vec![0, 0, 0, 0x18];
    mp4.extend_from_slice(b"ftypisom");
    mp4.extend_from_slice(&[0u8; 16]);
    let (mp4_sha, _, mp4_attachment) = env.seed_bytes(&mp4, "application/octet-stream").await;
    let MediaOutcome::Processed(mp4_meta) = processor
        .process_attachment(&mp4_attachment)
        .await
        .expect("mp4 processed")
    else {
        panic!("mp4 must be processed");
    };
    assert_eq!(mp4_meta.mime_type, "video/mp4");
    assert_eq!(mp4_meta.duration_ms, None);
    assert_eq!(
        processor.process_attachment(&mp4_attachment).await.unwrap(),
        MediaOutcome::AlreadyProcessed
    );
    assert_eq!(file_row(&env, &mp4_sha).await.mime_type, "video/mp4");
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

struct LogBufferGuard(Arc<Mutex<Vec<u8>>>);

impl Write for LogBufferGuard {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for LogBuffer {
    type Writer = LogBufferGuard;

    fn make_writer(&'a self) -> Self::Writer {
        LogBufferGuard(Arc::clone(&self.0))
    }
}

#[tokio::test]
async fn broken_jpeg_is_logged_and_original_and_file_row_stay_intact() {
    let buffer = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(buffer.clone())
        .finish();
    use tracing_subscriber::util::SubscriberInitExt as _;
    subscriber
        .try_init()
        .expect("install log capture subscriber");

    let env = TestEnv::new("broken").await;
    let broken = b"this is only text pretending to be a jpeg";
    let (sha, relative, attachment) = env.seed_bytes(broken, "image/jpeg").await;
    let before = file_row(&env, &sha).await;
    let processor = MediaProcessor::new(env.pool.clone(), &env.files_dir);
    let error = processor.process_attachment(&attachment).await.unwrap_err();
    assert!(
        matches!(error, MediaError::UnsupportedFormat(_)),
        "got {error:?}"
    );
    assert_eq!(
        std::fs::read(env.files_dir.join(&relative)).unwrap(),
        broken
    );
    assert_eq!(file_row(&env, &sha).await, before);
    assert!(
        !env.files_dir
            .join(&relative)
            .with_extension("thumb.webp")
            .exists()
    );

    let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
    assert!(output.contains("media processing failed"), "{output}");
    assert!(output.contains(&sha), "{output}");
}

#[tokio::test]
async fn binary_and_unsupported_images_are_rejected_without_touching_original() {
    let env = TestEnv::new("binary").await;
    let processor = MediaProcessor::new(env.pool.clone(), &env.files_dir);

    for bytes in [
        vec![0u8, 1, 2, 3, 0xAA, 0xBB, 0xCC, 0xDD],
        b"II*\0unsupported tiff bytes".to_vec(),
        b"%PDF-1.7 not an image".to_vec(),
    ] {
        let (sha, relative, attachment) = env.seed_bytes(&bytes, "application/octet-stream").await;
        let before = file_row(&env, &sha).await;
        let error = processor
            .process_attachment(&attachment)
            .await
            .expect_err("non-image must error");
        assert!(
            matches!(error, MediaError::UnsupportedFormat(_)),
            "got {error:?}"
        );
        assert_eq!(std::fs::read(env.files_dir.join(&relative)).unwrap(), bytes);
        assert_eq!(file_row(&env, &sha).await, before);
        assert_eq!(before.mime_type, "application/octet-stream");
        assert_eq!(before.width, None);
        assert_eq!(before.thumb_path, None);
    }
}

#[tokio::test]
async fn corrupted_png_reports_decode_error_and_keeps_original() {
    let env = TestEnv::new("corrupt-png").await;
    let png = encoded_image(ImageFormat::Png, 4, 4);
    let mut corrupted = png[..8].to_vec();
    corrupted.extend_from_slice(b"not a real png body");
    let (sha, relative, attachment) = env.seed_bytes(&corrupted, "application/png").await;
    let before = file_row(&env, &sha).await;
    let processor = MediaProcessor::new(env.pool.clone(), &env.files_dir);
    let error = processor.process_attachment(&attachment).await.unwrap_err();
    assert!(matches!(error, MediaError::Decode(_)), "got {error:?}");
    assert_eq!(
        std::fs::read(env.files_dir.join(&relative)).unwrap(),
        corrupted
    );
    assert_eq!(file_row(&env, &sha).await, before);
    assert!(
        !env.files_dir
            .join(format!("{}/{}/{}.thumb.webp", &sha[0..2], &sha[2..4], sha))
            .exists()
    );
}

#[tokio::test]
async fn resource_limits_reject_oversized_input_pixels_dimensions_and_alloc() {
    let env = TestEnv::new("limits").await;
    let png_size = encoded_image(ImageFormat::Png, 4, 4);
    let png_pixels = encoded_image(ImageFormat::Png, 5, 4);

    let (sha_size, _, attachment_size) = env.seed_bytes(&png_size, "image/png").await;
    let size_limited =
        MediaProcessor::new(env.pool.clone(), &env.files_dir).with_limits(MediaLimits {
            max_input_bytes: 8,
            ..MediaLimits::default()
        });
    let error = size_limited
        .process_attachment(&attachment_size)
        .await
        .unwrap_err();
    assert!(
        matches!(error, MediaError::InputTooLarge { limit: 8, .. }),
        "got {error:?}"
    );
    assert_eq!(file_row(&env, &sha_size).await.thumb_path, None);

    let (sha_pixels, _, attachment_pixels) = env.seed_bytes(&png_pixels, "image/png").await;
    let pixel_limited =
        MediaProcessor::new(env.pool.clone(), &env.files_dir).with_limits(MediaLimits {
            max_pixels: 1,
            ..MediaLimits::default()
        });
    let error = pixel_limited
        .process_attachment(&attachment_pixels)
        .await
        .unwrap_err();
    assert!(
        matches!(error, MediaError::PixelLimitExceeded { .. }),
        "got {error:?}"
    );
    assert_eq!(file_row(&env, &sha_pixels).await.thumb_path, None);

    // Use a fresh file for dimension limit so the duplicate bytes get their own row.
    let other_png = encoded_image(ImageFormat::Png, 3, 2);
    let (sha_dim, _, attachment_dim) = env.seed_bytes(&other_png, "image/png").await;
    let dimension_limited =
        MediaProcessor::new(env.pool.clone(), &env.files_dir).with_limits(MediaLimits {
            max_dimension: 1,
            max_pixels: 100,
            ..MediaLimits::default()
        });
    let error = dimension_limited
        .process_attachment(&attachment_dim)
        .await
        .unwrap_err();
    assert!(
        matches!(error, MediaError::DimensionLimitExceeded { .. }),
        "got {error:?}"
    );
    assert_eq!(file_row(&env, &sha_dim).await.thumb_path, None);

    let alloc_png = encoded_image(ImageFormat::Png, 5, 3);
    let (sha_alloc, _, attachment_alloc) = env.seed_bytes(&alloc_png, "image/png").await;
    let alloc_limited =
        MediaProcessor::new(env.pool.clone(), &env.files_dir).with_limits(MediaLimits {
            max_alloc_bytes: 1,
            ..MediaLimits::default()
        });
    let error = alloc_limited
        .process_attachment(&attachment_alloc)
        .await
        .unwrap_err();
    assert!(matches!(error, MediaError::Decode(_)), "got {error:?}");
    assert_eq!(file_row(&env, &sha_alloc).await.thumb_path, None);
}

#[tokio::test]
async fn invalid_identity_missing_rows_and_missing_originals_are_reported() {
    let env = TestEnv::new("identity").await;
    let processor = MediaProcessor::new(env.pool.clone(), &env.files_dir);

    let mut bad_sha = AttachmentStored {
        attachment_id: "att".into(),
        event_id: "$event".into(),
        sha256: "not-a-sha".into(),
        disk_path: "aa/bb/file.bin".into(),
        mime: None,
    };
    assert!(matches!(
        processor.process_attachment(&bad_sha).await,
        Err(MediaError::InvalidSha256(_))
    ));
    bad_sha.sha256 = "A".repeat(64);
    assert!(matches!(
        processor.process_attachment(&bad_sha).await,
        Err(MediaError::InvalidSha256(_))
    ));
    bad_sha.sha256 = "a".repeat(64);
    bad_sha.disk_path = format!("{}/{}/{}.bin", "aa", "aa", "a".repeat(64));
    assert!(matches!(
        processor.process_attachment(&bad_sha).await,
        Err(MediaError::FileNotFound(_))
    ));

    let png = encoded_image(ImageFormat::Png, 2, 2);
    let (sha, relative, attachment) = env.seed_bytes(&png, "image/png").await;
    let mut wrong_payload_path = attachment.clone();
    wrong_payload_path.disk_path = "00/00/other.bin".into();
    let error = processor
        .process_attachment(&wrong_payload_path)
        .await
        .unwrap_err();
    assert!(
        matches!(error, MediaError::InvalidDiskPath { .. }),
        "got {error:?}"
    );

    // Corrupt the stored row path (simulating bad DB data) and ensure it is rejected.
    match &env.pool {
        DbPool::Sqlite(pool) => {
            sqlx::query("UPDATE files SET disk_path = ? WHERE sha256 = ?")
                .bind("../../escape.bin")
                .bind(&sha)
                .execute(pool)
                .await
                .unwrap();
        }
        _ => unreachable!("SQLite test"),
    }
    let error = processor.process_attachment(&attachment).await.unwrap_err();
    assert!(
        matches!(error, MediaError::InvalidDiskPath { .. }),
        "got {error:?}"
    );

    // Restore the valid path but remove the physical file: I/O error is reported.
    match &env.pool {
        DbPool::Sqlite(pool) => {
            sqlx::query("UPDATE files SET disk_path = ? WHERE sha256 = ?")
                .bind(&relative)
                .bind(&sha)
                .execute(pool)
                .await
                .unwrap();
        }
        _ => unreachable!("SQLite test"),
    }
    std::fs::remove_file(env.files_dir.join(&relative)).unwrap();
    let error = processor.process_attachment(&attachment).await.unwrap_err();
    assert!(matches!(error, MediaError::Io(_)), "got {error:?}");
}

#[derive(Default)]
struct EventRecorder(Arc<Mutex<Vec<HookEvent>>>);

#[async_trait]
impl InternalHandler for EventRecorder {
    async fn post_commit(&self, event: &HookEvent) -> Result<(), HookError> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(event.clone());
        Ok(())
    }
}

#[tokio::test]
async fn attachment_stored_hook_processes_background_and_survives_broken_file() {
    let env = TestEnv::new("hook").await;
    let engine = HookEngine::new(env.pool.clone(), Default::default());
    register_media_hook(&engine, env.pool.clone(), &env.files_dir);
    assert!(
        engine
            .subscribed_events()
            .contains(&"attachment.stored".to_owned())
    );
    let recorder = Arc::new(EventRecorder::default());
    engine.register_shared(
        HookRegistration::new("recorder", "attachment.stored", HookPhase::PostCommit),
        recorder.clone(),
    );

    let png = encoded_image(ImageFormat::Png, 32, 16);
    let (sha, relative, _) = env.seed_bytes(&png, "image/png").await;
    let mxc = format!("mxc://localhost/{sha}");
    Repository::new(&env.pool)
        .upsert_media_map(&mxc, &sha)
        .await
        .unwrap();
    let event = NormalizedEvent::from_matrix(
        "media-source",
        "live",
        json!({
            "event_id": "$media-hook",
            "room_id": "!media:localhost",
            "sender": "@alice:localhost",
            "type": "m.room.message",
            "origin_server_ts": 1,
            "content": {"msgtype": "m.image", "body": "photo.png", "url": mxc}
        }),
        None,
    )
    .unwrap();
    let report = Ingestor::with_hooks(&env.pool, engine.clone())
        .ingest("media-source", "live", &[event])
        .await
        .expect("ingest succeeds with media hook");
    assert_eq!(report.inserted_events, 1);

    let events = recorder.0.lock().unwrap().clone();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].name, "attachment.stored");
    let payload = &events[0].payload;
    assert_eq!(payload["attachment_id"], "$media-hook:image");
    assert_eq!(payload["event_id"], "$media-hook");
    assert_eq!(payload["sha256"], sha);
    assert_eq!(payload["disk_path"], relative);
    assert_eq!(payload["mime"], "image/png");

    let record = wait_for_thumb(&env, &sha).await;
    assert_eq!(record.width, Some(32));
    assert_eq!(record.height, Some(16));
    assert_eq!(record.mime_type, "image/png");
    let thumb_path = env.files_dir.join(record.thumb_path.unwrap());
    assert!(thumb_path.is_file());
    assert!(image::open(&thumb_path).is_ok());

    // Invalid hook payload is logged/ignored, never panics or breaks the dispatcher.
    engine
        .emit_post_commit(&[HookEvent::new("attachment.stored", json!({"bad": true}))])
        .await;

    // Broken attachment described by a second message: ingest still succeeds and
    // neither CAS original nor files row are modified.
    let broken = b"still not an image";
    let (broken_sha, broken_relative, _) = env.seed_bytes(broken, "image/jpeg").await;
    let broken_mxc = format!("mxc://localhost/{broken_sha}");
    Repository::new(&env.pool)
        .upsert_media_map(&broken_mxc, &broken_sha)
        .await
        .unwrap();
    let broken_event = NormalizedEvent::from_matrix(
        "media-source",
        "live",
        json!({
            "event_id": "$media-broken",
            "room_id": "!media:localhost",
            "sender": "@alice:localhost",
            "type": "m.room.message",
            "origin_server_ts": 2,
            "content": {"msgtype": "m.image", "body": "broken.jpg", "url": broken_mxc}
        }),
        None,
    )
    .unwrap();
    let broken_report = Ingestor::with_hooks(&env.pool, engine)
        .ingest("media-source", "live", &[broken_event])
        .await
        .expect("broken media must not fail ingest");
    assert_eq!(broken_report.inserted_events, 1);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        std::fs::read(env.files_dir.join(&broken_relative)).unwrap(),
        broken
    );
    let broken_record = file_row(&env, &broken_sha).await;
    assert_eq!(broken_record.mime_type, "image/jpeg");
    assert_eq!(broken_record.width, None);
    assert_eq!(broken_record.height, None);
    assert_eq!(broken_record.thumb_path, None);
}

#[tokio::test]
async fn duplicate_event_does_not_emit_attachment_stored_again() {
    let env = TestEnv::new("hook-dedup").await;
    let engine = HookEngine::new(env.pool.clone(), Default::default());
    register_media_hook(&engine, env.pool.clone(), &env.files_dir);
    let recorder = Arc::new(EventRecorder::default());
    engine.register_shared(
        HookRegistration::new("recorder", "attachment.stored", HookPhase::PostCommit),
        recorder.clone(),
    );
    let png = encoded_image(ImageFormat::Png, 8, 8);
    let (sha, _, _) = env.seed_bytes(&png, "image/png").await;
    let mxc = format!("mxc://localhost/{sha}");
    Repository::new(&env.pool)
        .upsert_media_map(&mxc, &sha)
        .await
        .unwrap();
    let event = NormalizedEvent::from_matrix(
        "media-source",
        "live",
        json!({
            "event_id": "$dedup-hook",
            "room_id": "!dedup:localhost",
            "sender": "@alice:localhost",
            "type": "m.room.message",
            "origin_server_ts": 3,
            "content": {"msgtype": "m.image", "body": "a.png", "url": mxc}
        }),
        None,
    )
    .unwrap();
    Ingestor::with_hooks(&env.pool, engine.clone())
        .ingest("media-source", "live", std::slice::from_ref(&event))
        .await
        .unwrap();
    Ingestor::with_hooks(&env.pool, engine)
        .ingest("media-source", "live", &[event])
        .await
        .unwrap();
    // Duplicate ingest only projects nothing new, so attachment.stored is emitted
    // once (for the first event insert).
    assert_eq!(recorder.0.lock().unwrap().len(), 1);
    let record = wait_for_thumb(&env, &sha).await;
    assert_eq!(record.width, Some(8));
}
