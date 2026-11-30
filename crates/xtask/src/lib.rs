//! The stress harness of pg_argus (design section 13.3), run as
//! `cargo xtask stress`.

#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};

pub mod compare;
pub mod delivery;
pub mod env;
pub mod faults;
pub mod interrupt;
pub mod load;
pub mod measure;
pub mod report;
pub mod stress;
pub mod tier;

/// The workspace root, two levels above this crate's manifest.
pub fn workspace_root() -> Option<PathBuf> {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .map(Path::to_path_buf)
}
