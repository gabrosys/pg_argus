//! OTLP encoding (design sections 6.3, 9.2, 9.3, 9.5 and 9.6).
//!
//! [`Encoder::next_request`] turns the series of a [`Snapshot`] into
//! `ExportMetricsServiceRequest` bodies, one request per call, within the
//! limits of section 9.2. A [`Cursor`] says where the export is, and borrows
//! nothing, so the snapshot may change between two requests. [`Resource`]
//! holds the resource attributes of section 9.6. [`split`] halves a body that
//! the endpoint refused (section 9.3).
//!
//! The bodies are uncompressed protobuf: compression and transport belong to
//! the callers.
//!
//! [`Snapshot`]: crate::snapshot::Snapshot

mod metrics;
mod resource;
pub mod split;
mod winners;
mod wire;

pub use metrics::{Cursor, EncodedRequest, Encoder};
pub use resource::{Resource, ResourceAttributeError, ResourceInput, parse_resource_attributes};
