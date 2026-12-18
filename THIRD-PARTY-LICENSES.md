# Third-party licenses (se-memory / ChatSink)

Generated on 2026-12-18 from the locked dependency graph (`Cargo.lock`,
395 packages) and license metadata embedded in the local crate manifests
(devstack Cargo cache; `cargo metadata` could not be used offline because
the Windows/Redox-only `bitflags 1.3.2` crate is absent from the cache).
`Cargo.lock` is the source of truth for the exact versions; refresh this
table and `Cargo.lock` together when dependencies change.

## Project license and AGPL boundary

- **se-memory / se-memory-core / `se-memory` binary**: Apache-2.0, see [`LICENSE`](LICENSE).
- **matrix_connectors/ (mautrix-telegram and other mautrix bridges)**: AGPL-3.0
  upstream projects, distributed and run as **separate processes/containers**;
  no mautrix/AGPL code is linked into the `se-memory` binary. They talk to the
  core only over Matrix Client-Server/HTTP and filesystem/config boundaries.
- No package in the resolved dependency graph is GPL/AGPL-only. The only
  copyleft-family option found is `r-efi` (`MIT OR Apache-2.0 OR LGPL-2.1-or-later`);
  the permissive MIT/Apache alternative is used and it is not part of the Linux build.
- `sled` and `tower` are dev/benchmark dependencies only (not linked into the
  release binary); `image`, `kamadak-exif`, `redb`, `sqlite-vec`, `qdrant-client`,
  `reqwest`/`rustls` are optional Cargo features and are absent from builds where
  the corresponding feature is disabled (see `.doc/state/foundation.md`).

Missing local manifests (Windows/Redox-only packages not used on Linux; their
licenses are the standard permissive ones of those crates, to be refreshed on
the next online `cargo metadata`): `bitflags 1.3.2`, `redox_syscall 0.2.16`,
`winapi 0.3.9`, `winapi-i686-pc-windows-gnu 0.4.0`,
`winapi-x86_64-pc-windows-gnu 0.4.0`.

## Packages

| Package | Version | License |
|---|---|---|
| `adler2` | 2.0.1 | 0BSD OR MIT OR Apache-2.0 |
| `ahash` | 0.8.17 | MIT OR Apache-2.0 |
| `aho-corasick` | 1.1.5 | Unlicense OR MIT |
| `allocator-api2` | 0.2.22 | MIT OR Apache-2.0 |
| `android_system_properties` | 0.1.7 | MIT OR Apache-2.0 |
| `anstream` | 1.0.1 | MIT OR Apache-2.0 |
| `anstyle` | 1.0.15 | MIT OR Apache-2.0 |
| `anstyle-parse` | 1.0.1 | MIT OR Apache-2.0 |
| `anstyle-query` | 1.1.6 | MIT OR Apache-2.0 |
| `anstyle-wincon` | 3.0.12 | MIT OR Apache-2.0 |
| `anyhow` | 1.0.105 | MIT OR Apache-2.0 |
| `async-trait` | 0.1.92 | MIT OR Apache-2.0 |
| `atoi` | 2.0.0 | MIT |
| `atomic-waker` | 1.1.2 | Apache-2.0 OR MIT |
| `autocfg` | 1.5.2 | Apache-2.0 OR MIT |
| `axum` | 0.8.9 | MIT |
| `axum-core` | 0.5.6 | MIT |
| `base64` | 0.22.1 | MIT OR Apache-2.0 |
| `base64` | 0.23.1 | MIT OR Apache-2.0 |
| `base64ct` | 1.8.3 | Apache-2.0 OR MIT |
| `bit-set` | 0.8.0 | Apache-2.0 OR MIT |
| `bit-vec` | 0.8.0 | Apache-2.0 OR MIT |
| `bitflags` | 1.3.2 | see note above (not in offline cache; Windows/Redox target) |
| `bitflags` | 2.13.2 | MIT OR Apache-2.0 |
| `block-buffer` | 0.10.4 | MIT OR Apache-2.0 |
| `block-buffer` | 0.12.2 | MIT OR Apache-2.0 |
| `borrow-or-share` | 0.2.4 | MIT-0 |
| `bumpalo` | 3.20.4 | MIT OR Apache-2.0 |
| `bytecount` | 0.6.9 | Apache-2.0/MIT |
| `bytemuck` | 1.25.2 | Zlib OR Apache-2.0 OR MIT |
| `byteorder` | 1.5.1 | Unlicense OR MIT |
| `byteorder-lite` | 0.1.0 | Unlicense OR MIT |
| `bytes` | 1.12.2 | MIT |
| `cc` | 1.14.0 | MIT OR Apache-2.0 |
| `cfg-if` | 1.0.5 | MIT OR Apache-2.0 |
| `chacha20` | 0.10.2 | MIT OR Apache-2.0 |
| `chrono` | 0.4.46 | MIT OR Apache-2.0 |
| `clap` | 4.6.10 | MIT OR Apache-2.0 |
| `clap_builder` | 4.6.10 | MIT OR Apache-2.0 |
| `clap_derive` | 4.6.9 | MIT OR Apache-2.0 |
| `clap_lex` | 1.1.2 | MIT OR Apache-2.0 |
| `color_quant` | 1.1.0 | MIT |
| `colorchoice` | 1.0.6 | MIT OR Apache-2.0 |
| `const-oid` | 0.10.3 | Apache-2.0 OR MIT |
| `const-oid` | 0.9.6 | Apache-2.0 OR MIT |
| `core-foundation` | 0.10.1 | MIT OR Apache-2.0 |
| `core-foundation-sys` | 0.8.7 | MIT OR Apache-2.0 |
| `cpufeatures` | 0.2.17 | MIT OR Apache-2.0 |
| `cpufeatures` | 0.3.2 | MIT OR Apache-2.0 |
| `crc` | 3.4.0 | MIT OR Apache-2.0 |
| `crc-catalog` | 2.5.0 | MIT OR Apache-2.0 |
| `crc32fast` | 1.5.6 | MIT OR Apache-2.0 |
| `crossbeam-epoch` | 0.9.21 | MIT OR Apache-2.0 |
| `crossbeam-queue` | 0.3.14 | MIT OR Apache-2.0 |
| `crossbeam-utils` | 0.8.23 | MIT OR Apache-2.0 |
| `crypto-common` | 0.1.7 | MIT OR Apache-2.0 |
| `crypto-common` | 0.2.2 | MIT OR Apache-2.0 |
| `darling` | 0.20.11 | MIT |
| `darling` | 0.24.1 | MIT |
| `darling_core` | 0.20.11 | MIT |
| `darling_core` | 0.24.1 | MIT |
| `darling_macro` | 0.20.11 | MIT |
| `darling_macro` | 0.24.1 | MIT |
| `der` | 0.7.10 | Apache-2.0 OR MIT |
| `derive_builder` | 0.20.2 | MIT OR Apache-2.0 |
| `derive_builder_core` | 0.20.2 | MIT OR Apache-2.0 |
| `derive_builder_macro` | 0.20.2 | MIT OR Apache-2.0 |
| `digest` | 0.10.7 | MIT OR Apache-2.0 |
| `digest` | 0.11.3 | MIT OR Apache-2.0 |
| `displaydoc` | 0.2.7 | MIT OR Apache-2.0 |
| `dotenvy` | 0.15.7 | MIT |
| `dyn-clone` | 1.0.20 | MIT OR Apache-2.0 |
| `either` | 1.19.0 | MIT OR Apache-2.0 |
| `email_address` | 0.2.10 | MIT OR Apache-2.0 |
| `equivalent` | 1.0.3 | Apache-2.0 OR MIT |
| `errno` | 0.3.15 | MIT OR Apache-2.0 |
| `etcetera` | 0.8.0 | MIT OR Apache-2.0 |
| `event-listener` | 5.4.2 | Apache-2.0 OR MIT |
| `fancy-regex` | 0.14.0 | MIT |
| `fdeflate` | 0.3.7 | MIT OR Apache-2.0 |
| `find-msvc-tools` | 0.1.18 | MIT OR Apache-2.0 |
| `flate2` | 1.1.11 | MIT OR Apache-2.0 |
| `fluent-uri` | 0.3.2 | MIT |
| `flume` | 0.11.1 | Apache-2.0/MIT |
| `fnv` | 1.0.7 | Apache-2.0 / MIT |
| `foldhash` | 0.1.5 | Zlib |
| `form_urlencoded` | 1.2.3 | MIT OR Apache-2.0 |
| `fraction` | 0.15.4 | MIT OR Apache-2.0 |
| `fs2` | 0.4.3 | MIT/Apache-2.0 |
| `futures` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-channel` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-core` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-executor` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-intrusive` | 0.5.0 | MIT OR Apache-2.0 |
| `futures-io` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-macro` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-sink` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-task` | 0.3.34 | MIT OR Apache-2.0 |
| `futures-util` | 0.3.34 | MIT OR Apache-2.0 |
| `fxhash` | 0.2.1 | Apache-2.0/MIT |
| `generic-array` | 0.14.7 | MIT |
| `getrandom` | 0.2.17 | MIT OR Apache-2.0 |
| `getrandom` | 0.4.4 | MIT OR Apache-2.0 |
| `gif` | 0.14.2 | MIT OR Apache-2.0 |
| `h2` | 0.4.21 | MIT |
| `hashbrown` | 0.15.5 | MIT OR Apache-2.0 |
| `hashbrown` | 0.17.2 | MIT OR Apache-2.0 |
| `hashlink` | 0.10.0 | MIT OR Apache-2.0 |
| `heck` | 0.5.0 | MIT OR Apache-2.0 |
| `hex` | 0.4.3 | MIT OR Apache-2.0 |
| `hkdf` | 0.12.4 | MIT OR Apache-2.0 |
| `hmac` | 0.12.1 | MIT OR Apache-2.0 |
| `home` | 0.5.12 | MIT OR Apache-2.0 |
| `http` | 1.6.0 | MIT OR Apache-2.0 |
| `http-body` | 1.1.0 | MIT |
| `http-body-util` | 0.1.5 | MIT |
| `httparse` | 1.10.1 | MIT OR Apache-2.0 |
| `httpdate` | 1.0.4 | MIT OR Apache-2.0 |
| `hybrid-array` | 0.4.16 | MIT OR Apache-2.0 |
| `hyper` | 1.13.1 | MIT |
| `hyper-rustls` | 0.27.11 | Apache-2.0 OR ISC OR MIT |
| `hyper-timeout` | 0.5.2 | MIT OR Apache-2.0 |
| `hyper-util` | 0.1.22 | MIT |
| `iana-time-zone` | 0.1.65 | MIT OR Apache-2.0 |
| `iana-time-zone-haiku` | 0.1.2 | MIT OR Apache-2.0 |
| `icu_collections` | 2.4.0 | Unicode-3.0 |
| `icu_locale_core` | 2.4.0 | Unicode-3.0 |
| `icu_normalizer` | 2.4.0 | Unicode-3.0 |
| `icu_normalizer_data` | 2.4.0 | Unicode-3.0 |
| `icu_properties` | 2.4.0 | Unicode-3.0 |
| `icu_properties_data` | 2.4.0 | Unicode-3.0 |
| `icu_provider` | 2.4.0 | Unicode-3.0 |
| `ident_case` | 1.0.1 | MIT/Apache-2.0 |
| `idna` | 1.1.0 | MIT OR Apache-2.0 |
| `idna_adapter` | 1.2.2 | Apache-2.0 OR MIT |
| `image` | 0.25.10 | MIT OR Apache-2.0 |
| `image-webp` | 0.2.5 | MIT OR Apache-2.0 |
| `indexmap` | 2.15.0 | Apache-2.0 OR MIT |
| `instant` | 0.1.13 | BSD-3-Clause |
| `ipnet` | 2.12.3 | MIT OR Apache-2.0 |
| `is_terminal_polyfill` | 1.70.2 | MIT OR Apache-2.0 |
| `itertools` | 0.15.0 | MIT OR Apache-2.0 |
| `itoa` | 1.0.19 | MIT OR Apache-2.0 |
| `jiff` | 1.1.1 | Unlicense OR MIT |
| `jiff-core` | 1.1.1 | Unlicense OR MIT |
| `jiff-static` | 1.1.1 | Unlicense OR MIT |
| `jni` | 0.22.5 | MIT OR Apache-2.0 |
| `jni-macros` | 0.22.5 | MIT OR Apache-2.0 |
| `jni-sys` | 0.4.1 | MIT OR Apache-2.0 |
| `jni-sys-macros` | 0.4.1 | MIT OR Apache-2.0 |
| `js-sys` | 0.3.107 | MIT OR Apache-2.0 |
| `jsonschema` | 0.29.1 | MIT |
| `kamadak-exif` | 0.6.2 | BSD-2-Clause |
| `lazy_static` | 1.5.1 | MIT OR Apache-2.0 |
| `libc` | 0.2.191 | MIT OR Apache-2.0 |
| `libm` | 0.2.16 | MIT |
| `libredox` | 0.1.25 | MIT |
| `libsqlite3-sys` | 0.30.1 | MIT |
| `litemap` | 0.8.3 | Unicode-3.0 |
| `lock_api` | 0.4.14 | MIT OR Apache-2.0 |
| `log` | 0.4.35 | MIT OR Apache-2.0 |
| `matchers` | 0.2.0 | MIT |
| `matchit` | 0.8.4 | MIT AND BSD-3-Clause |
| `md-5` | 0.10.6 | MIT OR Apache-2.0 |
| `memchr` | 2.8.4 | Unlicense OR MIT |
| `mime` | 0.3.18 | MIT OR Apache-2.0 |
| `miniz_oxide` | 0.8.9 | MIT OR Zlib OR Apache-2.0 |
| `miniz_oxide` | 0.9.1 | MIT OR Zlib OR Apache-2.0 |
| `mio` | 1.2.6 | MIT |
| `moxcms` | 0.8.2 | BSD-3-Clause OR Apache-2.0 |
| `mutate_once` | 0.1.2 | BSD-2-Clause |
| `nu-ansi-term` | 0.50.3 | MIT |
| `num` | 0.4.3 | MIT OR Apache-2.0 |
| `num-bigint` | 0.4.8 | MIT OR Apache-2.0 |
| `num-bigint-dig` | 0.8.6 | MIT/Apache-2.0 |
| `num-cmp` | 0.1.0 | MIT/Apache-2.0 |
| `num-complex` | 0.4.6 | MIT OR Apache-2.0 |
| `num-integer` | 0.1.47 | MIT OR Apache-2.0 |
| `num-iter` | 0.1.46 | MIT OR Apache-2.0 |
| `num-rational` | 0.4.2 | MIT OR Apache-2.0 |
| `num-traits` | 0.2.19 | MIT OR Apache-2.0 |
| `once_cell` | 1.21.4 | MIT OR Apache-2.0 |
| `once_cell_polyfill` | 1.70.2 | MIT OR Apache-2.0 |
| `openssl-probe` | 0.2.2 | MIT OR Apache-2.0 |
| `outref` | 0.5.2 | MIT |
| `parking` | 2.2.1 | Apache-2.0 OR MIT |
| `parking_lot` | 0.11.2 | Apache-2.0/MIT |
| `parking_lot` | 0.12.5 | MIT OR Apache-2.0 |
| `parking_lot_core` | 0.8.6 | Apache-2.0/MIT |
| `parking_lot_core` | 0.9.12 | MIT OR Apache-2.0 |
| `pastey` | 0.2.3 | MIT OR Apache-2.0 |
| `pem-rfc7468` | 0.7.0 | Apache-2.0 OR MIT |
| `percent-encoding` | 2.3.2 | MIT OR Apache-2.0 |
| `pin-project` | 1.2.0 | Apache-2.0 OR MIT |
| `pin-project-internal` | 1.2.0 | Apache-2.0 OR MIT |
| `pin-project-lite` | 0.2.19 | Apache-2.0 OR MIT |
| `pkcs1` | 0.7.5 | Apache-2.0 OR MIT |
| `pkcs8` | 0.10.2 | Apache-2.0 OR MIT |
| `pkg-config` | 0.3.34 | MIT OR Apache-2.0 |
| `plain` | 0.2.3 | MIT/Apache-2.0 |
| `png` | 0.18.1 | MIT OR Apache-2.0 |
| `portable-atomic` | 1.15.0 | Apache-2.0 OR MIT |
| `portable-atomic-util` | 0.2.8 | Apache-2.0 OR MIT |
| `potential_utf` | 0.1.6 | Unicode-3.0 |
| `ppv-lite86` | 0.2.21 | MIT OR Apache-2.0 |
| `proc-macro2` | 1.0.107 | MIT OR Apache-2.0 |
| `prost` | 0.14.6 | Apache-2.0 |
| `prost-derive` | 0.14.6 | Apache-2.0 |
| `prost-types` | 0.14.6 | Apache-2.0 |
| `pxfm` | 0.2.2 | BSD-3-Clause OR Apache-2.0 |
| `qdrant-client` | 1.20.0 | Apache-2.0 |
| `quick-error` | 2.0.1 | MIT/Apache-2.0 |
| `quote` | 1.0.47 | MIT OR Apache-2.0 |
| `r-efi` | 7.2.0 | MIT OR Apache-2.0 OR LGPL-2.1-or-later |
| `rand` | 0.10.5 | MIT OR Apache-2.0 |
| `rand` | 0.8.8 | MIT OR Apache-2.0 |
| `rand_chacha` | 0.3.1 | MIT OR Apache-2.0 |
| `rand_core` | 0.10.1 | MIT OR Apache-2.0 |
| `rand_core` | 0.6.4 | MIT OR Apache-2.0 |
| `redb` | 5.0.1 | MIT OR Apache-2.0 |
| `redox_syscall` | 0.2.16 | see note above (not in offline cache; Windows/Redox target) |
| `redox_syscall` | 0.5.18 | MIT |
| `redox_syscall` | 0.9.5 | MIT |
| `ref-cast` | 1.0.27 | MIT OR Apache-2.0 |
| `ref-cast-impl` | 1.0.27 | MIT OR Apache-2.0 |
| `referencing` | 0.29.1 | MIT |
| `regex` | 1.13.2 | MIT OR Apache-2.0 |
| `regex-automata` | 0.4.19 | MIT OR Apache-2.0 |
| `regex-syntax` | 0.8.12 | MIT OR Apache-2.0 |
| `reqwest` | 0.13.5 | MIT OR Apache-2.0 |
| `ring` | 0.17.14 | Apache-2.0 AND ISC |
| `rmcp` | 3.13.0 | Apache-2.0 |
| `rmcp-macros` | 3.13.0 | Apache-2.0 |
| `rsa` | 0.9.10 | MIT OR Apache-2.0 |
| `rustc_version` | 0.4.1 | MIT OR Apache-2.0 |
| `rustls` | 0.23.49 | Apache-2.0 OR ISC OR MIT |
| `rustls-native-certs` | 0.8.5 | Apache-2.0 OR ISC OR MIT |
| `rustls-pki-types` | 1.16.0 | MIT OR Apache-2.0 |
| `rustls-platform-verifier` | 0.7.1 | MIT OR Apache-2.0 |
| `rustls-platform-verifier-android` | 0.2.0 | MIT OR Apache-2.0 |
| `rustls-webpki` | 0.103.17 | ISC |
| `rustversion` | 1.0.23 | MIT OR Apache-2.0 |
| `ryu` | 1.0.23 | Apache-2.0 OR BSL-1.0 |
| `schannel` | 0.1.31 | MIT |
| `schemars` | 1.2.3 | MIT |
| `schemars_derive` | 1.2.3 | MIT |
| `scopeguard` | 1.2.0 | MIT OR Apache-2.0 |
| `security-framework` | 3.7.0 | MIT OR Apache-2.0 |
| `security-framework-sys` | 2.17.0 | MIT OR Apache-2.0 |
| `semver` | 1.0.28 | MIT OR Apache-2.0 |
| `serde` | 1.0.230 | MIT OR Apache-2.0 |
| `serde_core` | 1.0.230 | MIT OR Apache-2.0 |
| `serde_derive` | 1.0.230 | MIT OR Apache-2.0 |
| `serde_derive_internals` | 0.30.0 | MIT OR Apache-2.0 |
| `serde_json` | 1.0.157 | MIT OR Apache-2.0 |
| `serde_path_to_error` | 0.1.20 | MIT OR Apache-2.0 |
| `serde_urlencoded` | 0.7.1 | MIT/Apache-2.0 |
| `serde_yaml` | 0.9.34+deprecated | MIT OR Apache-2.0 |
| `sha1` | 0.10.7 | MIT OR Apache-2.0 |
| `sha2` | 0.10.9 | MIT OR Apache-2.0 |
| `sha2` | 0.11.3 | MIT OR Apache-2.0 |
| `sharded-slab` | 0.1.7 | MIT |
| `shlex` | 2.0.1 | MIT OR Apache-2.0 |
| `signal-hook-registry` | 1.4.9 | MIT OR Apache-2.0 |
| `signature` | 2.2.0 | Apache-2.0 OR MIT |
| `simd-adler32` | 0.3.10 | MIT |
| `simd_cesu8` | 1.2.1 | Apache-2.0 OR MIT |
| `simdutf8` | 0.1.5 | MIT OR Apache-2.0 |
| `slab` | 0.4.12 | MIT |
| `sled` | 0.34.7 | MIT/Apache-2.0 |
| `smallvec` | 1.16.6 | MIT OR Apache-2.0 |
| `socket2` | 0.6.7 | MIT OR Apache-2.0 |
| `spin` | 0.9.9 | MIT |
| `spki` | 0.7.3 | Apache-2.0 OR MIT |
| `sqlite-vec` | 0.1.9 | MIT/Apache-2.0 |
| `sqlparser` | 0.53.0 | Apache-2.0 |
| `sqlx` | 0.8.6 | MIT OR Apache-2.0 |
| `sqlx-core` | 0.8.6 | MIT OR Apache-2.0 |
| `sqlx-macros` | 0.8.6 | MIT OR Apache-2.0 |
| `sqlx-macros-core` | 0.8.6 | MIT OR Apache-2.0 |
| `sqlx-mysql` | 0.8.6 | MIT OR Apache-2.0 |
| `sqlx-postgres` | 0.8.6 | MIT OR Apache-2.0 |
| `sqlx-sqlite` | 0.8.6 | MIT OR Apache-2.0 |
| `sse-stream` | 0.2.6 | MIT OR Apache-2.0 |
| `stable_deref_trait` | 1.2.1 | MIT OR Apache-2.0 |
| `stringprep` | 0.1.5 | MIT/Apache-2.0 |
| `strsim` | 0.11.1 | MIT |
| `subtle` | 2.6.1 | BSD-3-Clause |
| `syn` | 2.0.119 | MIT OR Apache-2.0 |
| `syn` | 3.0.10 | MIT OR Apache-2.0 |
| `sync_wrapper` | 1.0.3 | Apache-2.0 |
| `synstructure` | 0.14.0 | MIT |
| `thiserror` | 2.0.21 | MIT OR Apache-2.0 |
| `thiserror-impl` | 2.0.21 | MIT OR Apache-2.0 |
| `thread_local` | 1.1.10 | MIT OR Apache-2.0 |
| `tinystr` | 0.8.5 | Unicode-3.0 |
| `tinyvec` | 1.13.3 | Zlib OR Apache-2.0 OR MIT |
| `tokio` | 1.54.2 | MIT |
| `tokio-macros` | 2.7.2 | MIT |
| `tokio-rustls` | 0.26.6 | MIT OR Apache-2.0 |
| `tokio-stream` | 0.1.19 | MIT |
| `tokio-util` | 0.7.20 | MIT |
| `tonic` | 0.14.11 | MIT |
| `tonic-prost` | 0.14.11 | MIT |
| `tower` | 0.5.3 | MIT |
| `tower-http` | 0.6.11 | MIT |
| `tower-layer` | 0.3.3 | MIT |
| `tower-service` | 0.3.3 | MIT |
| `tracing` | 0.1.45 | MIT |
| `tracing-attributes` | 0.1.32 | MIT |
| `tracing-core` | 0.1.37 | MIT |
| `tracing-log` | 0.2.0 | MIT |
| `tracing-subscriber` | 0.3.24 | MIT |
| `try-lock` | 0.2.5 | MIT |
| `typenum` | 1.20.1 | MIT OR Apache-2.0 |
| `ulid` | 3.0.0 | MIT |
| `unicode-bidi` | 0.3.18 | MIT OR Apache-2.0 |
| `unicode-general-category` | 1.1.0 | Apache-2.0 |
| `unicode-ident` | 1.0.27 | (MIT OR Apache-2.0) AND Unicode-3.0 |
| `unicode-normalization` | 0.1.26 | (MIT OR Apache-2.0) AND Unicode-3.0 |
| `unicode-properties` | 0.1.5 | (MIT OR Apache-2.0) AND Unicode-3.0 |
| `unsafe-libyaml` | 0.2.11 | MIT |
| `untrusted` | 0.9.0 | ISC |
| `url` | 2.5.9 | MIT OR Apache-2.0 |
| `utf8_iter` | 1.1.0 | Apache-2.0 OR MIT |
| `utf8parse` | 0.2.2 | Apache-2.0 OR MIT |
| `utf_types` | 1.0.0 | Apache-2.0 OR MIT |
| `uuid` | 1.29.3 | Apache-2.0 OR MIT |
| `uuid-simd` | 0.8.0 | MIT |
| `valuable` | 0.1.1 | MIT |
| `vcpkg` | 0.2.15 | MIT/Apache-2.0 |
| `version_check` | 0.9.5 | MIT/Apache-2.0 |
| `vsimd` | 0.8.0 | MIT |
| `want` | 0.3.2 | MIT |
| `wasi` | 0.11.1+wasi-snapshot-preview1 | Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT |
| `wasite` | 0.1.0 | Apache-2.0 OR BSL-1.0 OR MIT |
| `wasm-bindgen` | 0.2.130 | MIT OR Apache-2.0 |
| `wasm-bindgen-futures` | 0.4.80 | MIT OR Apache-2.0 |
| `wasm-bindgen-macro` | 0.2.130 | MIT OR Apache-2.0 |
| `wasm-bindgen-macro-support` | 0.2.130 | MIT OR Apache-2.0 |
| `wasm-bindgen-shared` | 0.2.130 | MIT OR Apache-2.0 |
| `web-sys` | 0.3.107 | MIT OR Apache-2.0 |
| `web-time` | 1.1.0 | MIT OR Apache-2.0 |
| `webpki-root-certs` | 1.0.12 | CDLA-Permissive-2.0 |
| `weezl` | 0.1.12 | MIT OR Apache-2.0 |
| `whoami` | 1.6.1 | Apache-2.0 OR BSL-1.0 OR MIT |
| `winapi` | 0.3.9 | see note above (not in offline cache; Windows/Redox target) |
| `winapi-i686-pc-windows-gnu` | 0.4.0 | see note above (not in offline cache; Windows/Redox target) |
| `winapi-x86_64-pc-windows-gnu` | 0.4.0 | see note above (not in offline cache; Windows/Redox target) |
| `windows-core` | 0.62.2 | MIT OR Apache-2.0 |
| `windows-implement` | 0.60.2 | MIT OR Apache-2.0 |
| `windows-interface` | 0.59.3 | MIT OR Apache-2.0 |
| `windows-link` | 0.100.0 | MIT OR Apache-2.0 |
| `windows-link` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-link` | 0.2.1 | MIT OR Apache-2.0 |
| `windows-result` | 0.4.1 | MIT OR Apache-2.0 |
| `windows-strings` | 0.5.1 | MIT OR Apache-2.0 |
| `windows-sys` | 0.101.0 | MIT OR Apache-2.0 |
| `windows-sys` | 0.48.0 | MIT OR Apache-2.0 |
| `windows-sys` | 0.52.0 | MIT OR Apache-2.0 |
| `windows-sys` | 0.61.2 | MIT OR Apache-2.0 |
| `windows-targets` | 0.48.5 | MIT OR Apache-2.0 |
| `windows-targets` | 0.52.6 | MIT OR Apache-2.0 |
| `windows_aarch64_gnullvm` | 0.48.5 | MIT OR Apache-2.0 |
| `windows_aarch64_gnullvm` | 0.52.6 | MIT OR Apache-2.0 |
| `windows_aarch64_msvc` | 0.48.5 | MIT OR Apache-2.0 |
| `windows_aarch64_msvc` | 0.52.6 | MIT OR Apache-2.0 |
| `windows_i686_gnu` | 0.48.5 | MIT OR Apache-2.0 |
| `windows_i686_gnu` | 0.52.6 | MIT OR Apache-2.0 |
| `windows_i686_gnullvm` | 0.52.6 | MIT OR Apache-2.0 |
| `windows_i686_msvc` | 0.48.5 | MIT OR Apache-2.0 |
| `windows_i686_msvc` | 0.52.6 | MIT OR Apache-2.0 |
| `windows_x86_64_gnu` | 0.48.5 | MIT OR Apache-2.0 |
| `windows_x86_64_gnu` | 0.52.6 | MIT OR Apache-2.0 |
| `windows_x86_64_gnullvm` | 0.48.5 | MIT OR Apache-2.0 |
| `windows_x86_64_gnullvm` | 0.52.6 | MIT OR Apache-2.0 |
| `windows_x86_64_msvc` | 0.48.5 | MIT OR Apache-2.0 |
| `windows_x86_64_msvc` | 0.52.6 | MIT OR Apache-2.0 |
| `writeable` | 0.6.4 | Unicode-3.0 |
| `yoke` | 0.8.4 | Unicode-3.0 |
| `yoke-derive` | 0.8.4 | Unicode-3.0 |
| `zerocopy` | 0.8.66 | BSD-2-Clause OR Apache-2.0 OR MIT |
| `zerocopy-derive` | 0.8.66 | BSD-2-Clause OR Apache-2.0 OR MIT |
| `zerofrom` | 0.1.8 | Unicode-3.0 |
| `zerofrom-derive` | 0.1.8 | Unicode-3.0 |
| `zeroize` | 1.9.2 | Apache-2.0 OR MIT |
| `zerotrie` | 0.2.5 | Unicode-3.0 |
| `zerovec` | 0.11.9 | Unicode-3.0 |
| `zerovec-derive` | 0.11.7 | Unicode-3.0 |
| `zlib-rs` | 0.6.10 | Zlib |
| `zmij` | 1.0.23 | MIT |
| `zune-core` | 0.5.5 | MIT OR Apache-2.0 OR Zlib |
| `zune-jpeg` | 0.5.17 | MIT OR Apache-2.0 OR Zlib |
