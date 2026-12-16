# Состояние проекта se-memory (ChatSink)

**Правило:** файлы в этом каталоге всегда отражают *фактическое* состояние кода в репозитории, а не планы из `.doc/plan/`. Если код изменился — обнови соответствующий state-файл в том же коммите. Не пиши сюда то, чего в коде нет: нереализованное помечай явно как «не реализовано» со ссылкой на задачу плана.

**Обновлено:** задачи 05–08 (CS ingest, HS-shim и Hook Engine), ветка `feat/08-hook-engine`.

## Домены

| Файл | Что описывает | Статус |
|---|---|---|
| [foundation.md](foundation.md) | Workspace, конфиг, логирование, CLI, bootstrap, запуск, тесты | Реализовано в задаче 01; обновлено в 02–03 |
| [storage.md](storage.md) | SQL-слой: `DbPool` (SQLite/PostgreSQL/MySQL), `Dialect`, пулы, `after_connect`, раннер миграций с checksum, CI-матрица | Реализовано в задачах 02–03 |
| [schema.md](schema.md) | Таблицы ядра, backend FTS, репозитории и SearchProvider | Реализовано в задаче 03; MCP/плагины — будущие задачи |
| [ingest.md](ingest.md) | Matrix-нормализация, транзакционная запись, проекции и hook seam | Реализовано в задаче 04 |
| [hooks.md](hooks.md) | Hook Engine: реестр internal/preprocessor bindings, фазы, ошибки и аудит | Реализовано в задаче 08; loader и AI queue отложены |
| [matrix-cs-ingest.md](matrix-cs-ingest.md) | CS API sink, appservice auth/registry и идемпотентность send | Реализовано в задаче 05 |
| [hs-shim.md](hs-shim.md) | Matrix homeserver shim, media upload/download и локальный CAS; живой mautrix-гейт | Shim реализован в задаче 06; фаза A ожидает стенд задачи 07 |

Каждый новый домен добавляется строкой в эту таблицу и создаётся в коммите своей задачи.
