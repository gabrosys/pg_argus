//! PostgreSQL-independent core of pg_argus, so that `cargo test` covers it.

#![forbid(unsafe_code)]

// A panic must unwind: an abort is a crash for the postmaster (design S1).
#[cfg(panic = "abort")]
compile_error!("argus-core must be built with panic = \"unwind\" (design S1)");

pub mod clock;
pub mod collector;
pub mod convert;
pub mod definition;
pub mod export;
pub mod files;
pub mod gotext;
pub mod handoff;
pub mod http;
pub mod otlp;
pub mod pattern;
mod percent;
pub mod plan;
pub mod predicate;
pub mod read;
pub mod result;
pub mod selfmetrics;
pub mod settings;
pub mod snapshot;
#[cfg(test)]
mod testing;
pub mod value;
pub mod version;
pub mod wire;
pub mod yaml;
