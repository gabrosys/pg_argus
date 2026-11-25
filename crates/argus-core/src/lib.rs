//! PostgreSQL-independent core of pg_argus.
//!
//! This crate holds the code that needs no running PostgreSQL, so that
//! `cargo test` covers it. It has no `unsafe` code and links neither pgrx
//! nor an async runtime (design sections 1.3 and S1).

#![forbid(unsafe_code)]

pub mod clock;
pub mod collector;
pub mod convert;
pub mod definition;
pub mod gotext;
pub mod handoff;
pub mod http;
pub mod otlp;
pub mod pattern;
mod percent;
pub mod result;
pub mod snapshot;
pub mod value;
pub mod version;
pub mod yaml;
