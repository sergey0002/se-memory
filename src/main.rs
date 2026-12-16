//! Thin binary shell: all behaviour lives in `se-memory-core`
//! (`core::run`); `main` only forwards the exit code.

use se_memory_core as core;

fn main() {
    std::process::exit(core::run());
}
