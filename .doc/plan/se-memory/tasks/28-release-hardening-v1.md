# 28 — Харденинг релиза v1 и чек-лист приёмки M1–M7

**Этап:** замыкающая · **Порядок:** 28 · **Зависит от:** всех предыдущих (ключевые гейты: 07, 14, 15, 20, 22, 24, 26, 27)

## Цель

Собрать v1 из готовых этапов: безопасность, перформанс в заявленных бюджетах, бэкап/восстановление, документация, лицензионная чистота и полный прогон критериев ТЗ §20.

## Вход

- ТЗ §4 (NFR), §19 (безопасность), §20 (roadmap/приёмка), §21 (открытые), задачи 01–27

## Работы

- [x] Безопасность: bind loopback по умолчанию во всех серверах (sink/API/MCP); секреты только `*_env`, маскирование в логах; registration-файлы 0600; plugin DDL-guard регрессионные тесты (чужой префикс, DROP чужих таблиц); параметризация аудит-`grep` по коду — *сделано: loopback default/валидация non-loopback+bearer/warn; config URL без userinfo/query/fragment и без эха; sanitize importers/tailer/AI/Jira/vectorizer/backfill/MCP проверены тестами; registration 0600 (`InsecurePermissions`, оба `REPLACE_ME_*` в as/hs, symlink/no-follow `UnsafeRegistration`, lstat/fstat), `matrix_connectors/telegram/README.md`; DDL-guard регрессии в `core/tests/release_hardening.rs`; SQL-аудит исправил `knowledge.rs` (bind имени плагина) и `session_mcp.rs` (LIMIT/OFFSET bind), команда/результат — в `.doc/state/release-hardening.md`.*
- [x] Перф и RAM: замер RSS idle SQLite (цель 10–30 МБ, NFR-1) по методике аудита C4 — медиана серии `ps -o rss=` после warm-up + пик `/usr/bin/time -v` на приёме батча, обе цифры в чек-лист; запись батчами на синтетике (генератор синтетического корпуса — фикстура в тестах этой задачи, переиспользуется замерами 16/20); решение по PG-партиционированию при больших объёмах (§21.5 — только если синтетика показывает необходимость); multi-project замер JOIN vs материализованный `message_projects` (§21.4, решение из задачи 16 перепроверить цифрами) — *сделано (release, default features): RSS idle **16.82 МБ** (median 25×`ps -o rss=` после warm-up 2 с, 17 224 КБ), пик на батче 2000 CS **23.05 МБ** (`/usr/bin/time` отсутствует → `VmHWM`/`ru_maxrss`, честно); synthetic generator `core/tests/support/synthetic.rs`, ignored-бенчи: batch 10k 7.9 с ≈1266 msg/s, scale 10k/100k ≈1164/1052 msg/s (БД 10.6/103.9 МБ, list50 3/29 мс); §21.4: страница JOIN 17.7 мс vs materialized 18.9 мс, COUNT 85.6 vs 15.7 мс, материализация 135 мс → **оставляем JOIN**; §21.5: **партиционирование PG для v1 не требуется**, отложено до live PG >10M. Все цифры/методика — `.doc/state/release-hardening.md`, чек-лист — `.doc/state/release-checklist.md`.*
- [x] Бэкап/восстановление: БД (SQLite `VACUUM INTO`/dump, PG/MySQL dump) и файлы CAS (rsync/rclone) — скрипт + проверенное восстановление на чистом каталоге; лог не бэкапится как данные — *сделано: `sqlite3` CLI отсутствует → Rust/sqlx `core/src/backup.rs` + CLI `backup`/`restore` (`VACUUM INTO` + `PRAGMA integrity_check` + manifest v2 sha256/per-file CAS sha256, path/symlink/containment validation, staged atomic restore в чистый target, `out_dir` absent/empty policy, 0700/0600); `scripts/backup.sh`/`scripts/restore.sh`; PG/MySQL команды (`pg_dump`/`pg_restore`, `mysqldump`/`mysql`, `rsync`/`rclone`) документированы, живьём не проверялись; roundtrip/ tampered-manifest/CAS/atomic-rollback/repeated-backup тесты SQLite+CAS в `release_hardening`/`tests/cli.rs` + ручной `serve`/MCP stdio smoke на восстановленной БД (2 чата, лог не восстановлен, bearer не в логе).*
- [x] Лицензии/граница: ядро Apache-2.0 (LICENSE в репозитории), mautrix-коннекторы — отдельные процессы/дистрибуция, AGPL не втягивается в бинарь ядра; список зависимостей с лицензиями — *сделано: добавлен полный `LICENSE` (Apache-2.0, `Copyright 2026 sergey0002`); `THIRD-PARTY-LICENSES.md` — таблица 393 пакетов из `Cargo.lock`/локальных crate-манифестов (пробел: 5 Windows/Redox-only пакетов без manifest в offline-кэше, отмечено явно); GPL/AGPL-only транзитивно нет (`r-efi` имеет permissive alternative, не Linux); mautrix AGPL — отдельные процессы, не линкуется.*
- [x] Документация: README (быстрый старт: sqlite-режим одной командой), примеры `config.yaml`, `matrix_connectors/telegram/driver.yaml` актуальный, раздел «ограничения v1» (нет federation/E2EE/UI, backfill до логина, multi-project) — *сделано: README переписан (quick start `CHATSINK_MCP_TOKEN=... cargo run --release -- serve`, таблица портов/защиты, минимальный конфиг/env, плагины/импорт, Telegram/0600/`driver.yaml` not pinned + FR-2.5, бэкап/восстановление, опциональные модули/перф, честные «Ограничения v1», ссылки на state/чек-лист/лицензии); `config.yaml` комментарии quick start/backup; `matrix_connectors/telegram/driver.yaml` актуализирован (`mode: config_only`, `not pinned`); README коннектора обновлён.*
- [x] Полный чек-лист §20 таблице приёмки по M1–M7: каждый критерий — тест/замер/ссылка на задачу, расхождения — в Known issues, а не молча — *сделано: таблица M1–M7 (+M4.5) с доказательствами/статусами в `.doc/state/release-checklist.md`, Known issues сведены там и в `.doc/state/release-hardening.md`; сводка ниже.*

## Не входит

ClickHouse-проекция (NFR/FR-3.2 — только трейт-задел), UI, federation, новые коннекторы сверх 26.

## Приёмка

- [x] Все критерии M1–M7 из ТЗ §20 отмечены выполненными или вынесены в Known issues с причинами — *таблица `.doc/state/release-checklist.md`; live 07 mautrix/TG, PG/MySQL/Qdrant/Jira/LLM, multi-project knowledge (первый проект), leases P2, cross-encoder, внешний граф, media video, реальные экспорты — Known issues с причинами, не выдаются за выполненные.*
- [x] Восстановление из бэкапа на чистой машине даёт работоспособный sink+MCP на тех же данных — *проверено: roundtrip SQLite+CAS (`release_hardening`, `tests/cli.rs`) и ручной e2e релизным бинарём через `scripts/backup.sh`/`restore.sh`: на восстановленной БД MCP stdio `list_chats` = 2 чата, `serve` отвечает sink 200/API 401→200/MCP 401, SIGINT exit 0; лог не в бэкапе, секреты не в логе.*
- [x] `cargo test`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check` — зелёные на релизном профиле; один бинарь запускается без внешних процессов в SQLite-режиме — *полные прогоны: default 469 passed/5 ignored, media 489/5, release 469/5; fmt/clippy зелёные; `cargo check --no-default-features` зелёный; release-бинарь `serve` на SQLite поднимает sink/API/MCP без внешних процессов (замер RSS/батча + smoke).*

## Проверка

```bash
cargo test --quiet --release
cargo clippy --all-targets -- -D warnings && cargo fmt --check
# чек-лист приёмки - таблица в этом файле по мере закрытия пунктов
```


## Итог задачи 28 (ветка `feat/28-hardening`, 2026-12-18)

Полный отчёт с цифрами, методикой и командами — `.doc/state/release-hardening.md`;
таблица приёмки M1–M7 — `.doc/state/release-checklist.md`. Основные изменения:
`core/src/backup.rs` + CLI `backup`/`restore`; `scripts/backup.sh`/`restore.sh`;
`core/tests/support/synthetic.rs`; `core/tests/release_hardening.rs` (15 passed + 3 ignored
perf-бенча) + `ai_queue::thousand_messages_survive_restart_without_task_loss`; правки безопасности в `config.rs` (URL/loopback), `matrix_cs.rs` (0600),
`importers/common.rs` (redaction), `knowledge.rs`/`session_mcp.rs` (SQL bind);
`LICENSE` (канонический Apache-2.0), `THIRD-PARTY-LICENSES.md`, `README.md`,
`matrix_connectors/telegram/*`, `scripts/rss_smoke.sh`,
`.doc/state/{release-hardening,release-checklist,README,foundation,storage,plugins,mcp,schema}.md`.

### Исправления по ревью (2026-12-18)

- **Manifest/path traversal:** manifest v2 с фиксированными `db.sqlite`/`files`, полным
  списком CAS `{path,size_bytes,sha256}`; безопасные относительные пути, canonical
  containment, запрет symlink/no-follow, отказ до копирования (тесты `../`/absolute/symlink).
- **CAS-целостность:** restore сверяет наличие/размер/sha256 каждого CAS-файла, отсутствие
  лишних, `cas_bytes`, sha256/integrity БД; missing/corrupt/extra/substituted → ошибка без
  публикации target.
- **Атомарность restore/backup:** staging БД+CAS рядом с target, полная проверка, затем
  публикация CAS→БД no-clobber с откатом; отказ при существующей БД/непустом files_dir;
  `out_dir` только absent/empty (непустой отклоняется без изменений), `backup_sqlite` —
  temp+rename без pre-delete; права каталогов 0700/файлов 0600.
- **Registration:** проверяются оба токена (placeholder только если оба `REPLACE_ME_*`),
  symlink/подмена отклоняются, metadata того же fd, `0600`/строже.
- **Прочее:** `LICENSE` сверен с `/usr/share/common-licenses/Apache-2.0` (канон + copyright);
  тест импортёров с секретом в пути битого файла (`report.last_error`/лог редактированы);
  тест 1000 сообщений AI; `scripts/rss_smoke.sh`; state/checklist обновлены (JOIN-замер,
  M1/06 phase A gate, M3 1000 test, Jira masking wording, synthetic generator usage).

**Known issues (не выполнено/не проверено живьём):** задача 07 — живой mautrix-telegram/Telegram
и пин версии моста (M1 live-часть); живые PG/MySQL/Qdrant/pgvector/Jira/HTTPS/LLM endpoints;
PG-партиционирование >10M отложено до live PG-бенчмарка; multi-project knowledge_extractor
обрабатывает только первый проект; leases P2, cross-encoder rerank, внешний граф
Ladybug/Neo4j, media duration видео/транскрипция/ffmpeg, UI/federation/E2EE, webhook Jira,
CLI `backfill` заглушка; реальные экспорты проверены только на фикстурах; `/usr/bin/time`
и `sqlite3` CLI отсутствуют (использованы `VmHWM`/`ru_maxrss` и Rust/sqlx `VACUUM INTO`).
