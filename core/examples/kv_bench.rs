//! Reproducible KV benchmark for task 23: redb 5.0.1 vs sled 0.34.7 on the
//! AI cache/dedup scenario.
//!
//! Run from the core package (or with `-p se-memory-core` from the workspace):
//! `cargo run --release --offline --locked -p se-memory-core --features kv --example kv_bench`
//! (or `cargo run --release --features kv --example kv_bench` inside `core/`).
//!
//! Scenario per run: N=5000 durable puts (32-byte key, 256-byte value,
//! commit/flush per put), 20000 random reads, close/reopen persistence check,
//! on-disk size. Three runs are printed with the date; raw output is stored in
//! `bench/kv-bench-result.txt`.

use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use sha2::{Digest, Sha256};

const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");
const N: usize = 5000;
const READS: usize = 20000;
const VALUE_LEN: usize = 256;
const RUNS: usize = 3;

fn key(i: usize) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(format!("cache-key-{i}").as_bytes());
    hasher.finalize().into()
}

fn value(i: usize) -> Vec<u8> {
    let mut value = vec![b'x'; VALUE_LEN];
    value[..8].copy_from_slice(&(i as u64).to_be_bytes());
    value
}

fn dir_size(path: &Path) -> u64 {
    let mut total = 0;
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let entry_path = entry.path();
            if entry_path.is_dir() {
                total += dir_size(&entry_path);
            } else if let Ok(metadata) = entry.metadata() {
                total += metadata.len();
            }
        }
    }
    total
}

struct Measurements {
    write_ops_s: f64,
    read_ops_s: f64,
    disk_bytes: u64,
    persisted: bool,
}

fn run_redb(root: &Path) -> Measurements {
    let db_dir = root.join("redb");
    let path = db_dir.join("kv.redb");
    std::fs::create_dir_all(&db_dir).unwrap();
    let db = Database::create(&path).unwrap();
    {
        let write = db.begin_write().unwrap();
        {
            let _table = write.open_table(TABLE).unwrap();
        }
        write.commit().unwrap();
    }

    let start = Instant::now();
    for i in 0..N {
        let key = key(i);
        let value = value(i);
        let write = db.begin_write().unwrap();
        {
            let mut table = write.open_table(TABLE).unwrap();
            table.insert(&key[..], &value[..]).unwrap();
        }
        write.commit().unwrap();
    }
    let write_ops_s = N as f64 / start.elapsed().as_secs_f64();

    let start = Instant::now();
    let mut found = 0usize;
    for j in 0..READS {
        let i = (j * 7919) % N;
        let key = key(i);
        let read = db.begin_read().unwrap();
        let table = read.open_table(TABLE).unwrap();
        if table.get(&key[..]).unwrap().is_some() {
            found += 1;
        }
    }
    let read_ops_s = READS as f64 / start.elapsed().as_secs_f64();
    assert_eq!(found, READS);
    drop(db);

    let disk_bytes = dir_size(&db_dir);
    let reopened = Database::open(&path).unwrap();
    let read = reopened.begin_read().unwrap();
    let table = read.open_table(TABLE).unwrap();
    let persisted =
        table.get(&key(0)[..]).unwrap().is_some() && table.get(&key(N - 1)[..]).unwrap().is_some();
    drop(table);
    drop(read);
    drop(reopened);
    Measurements {
        write_ops_s,
        read_ops_s,
        disk_bytes,
        persisted,
    }
}

fn run_sled(root: &Path) -> Measurements {
    let path = root.join("sled");
    std::fs::create_dir_all(&path).unwrap();
    let db = sled::open(&path).unwrap();

    let start = Instant::now();
    for i in 0..N {
        let key = key(i);
        let value = value(i);
        db.insert(key, value).unwrap();
        db.flush().unwrap();
    }
    let write_ops_s = N as f64 / start.elapsed().as_secs_f64();

    let start = Instant::now();
    let mut found = 0usize;
    for j in 0..READS {
        let i = (j * 7919) % N;
        if db.get(key(i)).unwrap().is_some() {
            found += 1;
        }
    }
    let read_ops_s = READS as f64 / start.elapsed().as_secs_f64();
    assert_eq!(found, READS);
    drop(db);

    let disk_bytes = dir_size(&path);
    let reopened = sled::open(&path).unwrap();
    let persisted =
        reopened.get(key(0)).unwrap().is_some() && reopened.get(key(N - 1)).unwrap().is_some();
    drop(reopened);
    Measurements {
        write_ops_s,
        read_ops_s,
        disk_bytes,
        persisted,
    }
}

fn temp_root(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let root = std::env::temp_dir().join(format!(
        "se-memory-kv-bench-{tag}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn main() {
    let date = chrono::Utc::now().format("%Y-%m-%d");
    println!(
        "date={date} scenario=ai_cache_dedup N_puts={N} N_reads={READS} value_bytes={VALUE_LEN} durable_flush_per_put=true runs={RUNS}"
    );
    for run in 1..=RUNS {
        let root = temp_root(&format!("run{run}"));
        let redb = run_redb(&root);
        let sled = run_sled(&root);
        println!(
            "run={run} redb 5.0.1 write_ops_s={:.1} read_ops_s={:.1} disk_bytes={} persisted_after_reopen={}",
            redb.write_ops_s, redb.read_ops_s, redb.disk_bytes, redb.persisted
        );
        println!(
            "run={run} sled 0.34.7 write_ops_s={:.1} read_ops_s={:.1} disk_bytes={} persisted_after_reopen={}",
            sled.write_ops_s, sled.read_ops_s, sled.disk_bytes, sled.persisted
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
