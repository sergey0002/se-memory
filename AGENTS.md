# AGENTS.md проекта se-memory

Правила для агентов и субагентов, работающих с этим репозиторием. Общие правила окружения — в `~/.config/opencode/AGENTS.md` и `/home/newuser/projects/AGENTS.md`; здесь — проектная специфика.

## Документация

- Состояние кода — `.doc/state/` (по доменам, актуализируется в том же коммите, что и код).
- Планы и задачи — `.doc/plan/se-memory/` (`plan.md`, `tasks/*.md`); выполненные планы после проверки переносить в `.doc/plan/archive/` с итогом.
- Не выдавать непроверенное за факт: после правок обновлять затронутые state-файлы.

## Cargo и тесты (диск/CPU)

- Профиль dev/test в `Cargo.toml`: `debug = 0`, `incremental = false`; `.cargo/config.toml`: `jobs = 2`. Не возвращать DWARF/incremental в dev без причины — это раздувает `target/` и грузит `ext4.vhdx`.
- Сначала точечные проверки: `cargo test --test <target>`, `cargo check -p se-memory-core`, нужная фича (`--features media`). Полный `cargo test --workspace` и тяжёлый coverage-замер — только в конце задачи/в CI.
- Зависимости уже в кэше Cargo (`CARGO_HOME` в devstack): при неизменном `Cargo.lock` использовать `--offline --locked`, не перекачивать и не переустанавливать toolchain/крейты.
- Не запускать несколько тяжёлых `cargo test`/`clippy` одновременно в разных worktree. Для worktree использовать один `target` (общий `CARGO_TARGET_DIR` или `tmp/`-каталог), после завершения задачи удалять его.
- `target/` — только артефакты сборки, в git не коммитить; удалять целиком (`rm -rf target`) безопасно, пересборка идёт из кэша.

## Регулярная очистка

- В начале работы и перед тяжёлыми прогонами проверять `du -sh target tmp`; при `target` > ~8 ГБ или после завершения/слияния задачи чистить `target` (или `cargo clean -p <пакет>`).
- Временные файлы агентов — только в `<корень проекта>/tmp/` (исключён через `.git/info/exclude`, не в `.gitignore`). После задачи удалять `tmp/*-target`, `tmp/*.log`, старые coverage-каталоги и временные worktree-каталоги.
- Worktree, созданные под задачу, удалять после мержа/остановки: `git worktree remove --force <path>`; удалять и связанные с ними `*-target` в `tmp/`.
- Не удалять `target/`/worktree/каталоги, которые ещё использует активный процесс или субагент (проверить `ps aux | grep cargo` и `git worktree list`).
