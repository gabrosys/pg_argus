//! OTLP encoding (design sections 6.3, 9.2, 9.3, 9.5 and 9.6).

mod metrics;
mod resource;
pub mod split;
mod winners;

pub use metrics::{Cursor, EncodedRequest, Encoder};
pub use resource::{
    Resource, ResourceAttributeError, ResourceInput, parse_resource_attributes,
    resource_attributes_valid,
};
