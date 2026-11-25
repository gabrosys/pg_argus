//! Resource attributes (design sections 4.6 and 9.6).

use std::error::Error;
use std::fmt;

use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::resource::v1::Resource as ProtoResource;
use prost::Message;

/// The attributes of the table of section 9.6. The extra attributes cannot
/// take any of these keys, also when the table leaves one out.
const TABLE_KEYS: [&str; 10] = [
    "service.name",
    "service.namespace",
    "service.instance.id",
    "k8s.namespace.name",
    "k8s.pod.name",
    "k8s.pod.uid",
    "k8s.node.name",
    "k8s.container.name",
    "host.name",
    "db.system.name",
];

/// What the resource is made of, as the caller read it. An empty string
/// counts as not set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResourceInput {
    /// `pg_argus.service_name`.
    pub service_name: String,
    /// `OTEL_SERVICE_NAME`.
    pub otel_service_name: String,
    /// `CLUSTER_NAME`, set by CloudNativePG in the instance pod.
    pub cluster_name_env: String,
    /// The `cluster_name` setting of the server.
    pub cluster_name_setting: String,
    /// `NAMESPACE`.
    pub namespace: String,
    /// `POD_NAME`.
    pub pod_name: String,
    /// `POD_UID`.
    pub pod_uid: String,
    /// `NODE_NAME`.
    pub node_name: String,
    /// The host name of the server.
    pub host_name: String,
    /// The port of the server.
    pub port: u16,
    /// The attributes of `pg_argus.resource_attributes`, as
    /// [`parse_resource_attributes`] gives them.
    pub extra_guc: Vec<(String, String)>,
    /// The attributes of `OTEL_RESOURCE_ATTRIBUTES`.
    pub extra_env: Vec<(String, String)>,
}

/// The resource of an export: string attributes in a fixed order.
///
/// The order is that of the table of section 9.6, which leaves out what is
/// not set, then the extra attributes: first those of the GUC, then those of
/// the environment, each in the order it was given. Of a key that is given
/// twice, the first one stays, so the GUC wins over the environment. The
/// order never changes between calls with the same input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resource {
    attributes: Vec<(String, String)>,
    /// The `Resource` message.
    encoded: Vec<u8>,
}

impl Resource {
    /// The resource for `input`.
    ///
    /// Where the table has `<NAMESPACE>.<POD_NAME>.postgres` and `NAMESPACE`
    /// is not set, the instance id is `<POD_NAME>.postgres`. Without a pod
    /// and without a host name there is no instance id.
    #[must_use]
    pub fn new(input: &ResourceInput) -> Self {
        let mut attributes: Vec<(String, String)> = Vec::new();
        let mut push = |key: &str, value: String| {
            if !value.is_empty() {
                attributes.push((key.to_owned(), value));
            }
        };
        let set = |s: &String| !s.is_empty();
        let service = [
            &input.service_name,
            &input.otel_service_name,
            &input.cluster_name_env,
            &input.cluster_name_setting,
        ]
        .into_iter()
        .find(|s| set(s))
        .map_or_else(|| "postgresql".to_owned(), Clone::clone);
        push("service.name", service);
        push("service.namespace", input.namespace.clone());
        let instance = if set(&input.pod_name) {
            if set(&input.namespace) {
                format!("{}.{}.postgres", input.namespace, input.pod_name)
            } else {
                format!("{}.postgres", input.pod_name)
            }
        } else if set(&input.host_name) {
            format!("{}:{}", input.host_name, input.port)
        } else {
            String::new()
        };
        push("service.instance.id", instance);
        push("k8s.namespace.name", input.namespace.clone());
        push("k8s.pod.name", input.pod_name.clone());
        push("k8s.pod.uid", input.pod_uid.clone());
        push("k8s.node.name", input.node_name.clone());
        if set(&input.pod_name) {
            push("k8s.container.name", "postgres".to_owned());
        }
        push("host.name", input.host_name.clone());
        push("db.system.name", "postgresql".to_owned());
        for (key, value) in input.extra_guc.iter().chain(&input.extra_env) {
            let taken = TABLE_KEYS.contains(&key.as_str())
                || attributes.iter().any(|(have, _)| have == key);
            if !key.is_empty() && !taken {
                attributes.push((key.clone(), value.clone()));
            }
        }
        let encoded = ProtoResource {
            attributes: attributes
                .iter()
                .map(|(k, v)| string_attribute(k, v))
                .collect(),
            ..ProtoResource::default()
        }
        .encode_to_vec();
        Self {
            attributes,
            encoded,
        }
    }

    /// The attributes, in order.
    #[must_use]
    pub fn attributes(&self) -> &[(String, String)] {
        &self.attributes
    }

    /// The `Resource` message, encoded.
    pub(crate) fn encoded(&self) -> &[u8] {
        &self.encoded
    }
}

fn string_attribute(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_owned(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.to_owned())),
        }),
        key_strindex: 0,
    }
}

/// Why a list of resource attributes is refused. The numbers count the
/// elements of the list from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceAttributeError {
    /// An element is empty.
    Empty(usize),
    /// An element has no `=`.
    NoSeparator(usize),
    /// An element has no key.
    EmptyKey(usize),
    /// A `%` is not followed by two hexadecimal digits.
    BadEscape(usize),
    /// A value is not UTF-8 once it is decoded.
    NotUtf8(usize),
}

impl fmt::Display for ResourceAttributeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty(n) => write!(f, "element {n} of the resource attributes is empty"),
            Self::NoSeparator(n) => {
                write!(f, "element {n} of the resource attributes has no \"=\"")
            }
            Self::EmptyKey(n) => write!(f, "element {n} of the resource attributes has no key"),
            Self::BadEscape(n) => write!(
                f,
                "element {n} of the resource attributes has an invalid percent escape"
            ),
            Self::NotUtf8(n) => write!(
                f,
                "element {n} of the resource attributes is not valid UTF-8 after decoding"
            ),
        }
    }
}

impl Error for ResourceAttributeError {}

/// Reads `key=value` pairs separated by commas, as
/// `OTEL_RESOURCE_ATTRIBUTES` and `pg_argus.resource_attributes` give them.
///
/// Blanks around a key and around a value are trimmed, and a value is
/// percent-decoded. A key is taken as it is. A value may hold `=`. A list
/// that is empty or only blanks gives no attribute. An element that is
/// empty, has no `=` or no key, or has a bad escape, refuses the whole list.
///
/// # Errors
///
/// [`ResourceAttributeError`], with the number of the element.
pub fn parse_resource_attributes(
    list: &str,
) -> Result<Vec<(String, String)>, ResourceAttributeError> {
    if list.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for (n, element) in list.split(',').enumerate() {
        let n = n.saturating_add(1);
        if element.trim().is_empty() {
            return Err(ResourceAttributeError::Empty(n));
        }
        let (key, value) = element
            .split_once('=')
            .ok_or(ResourceAttributeError::NoSeparator(n))?;
        let key = key.trim();
        if key.is_empty() {
            return Err(ResourceAttributeError::EmptyKey(n));
        }
        out.push((key.to_owned(), percent_decode(value.trim(), n)?));
    }
    Ok(out)
}

fn percent_decode(value: &str, element: usize) -> Result<String, ResourceAttributeError> {
    let mut out = Vec::with_capacity(value.len());
    let mut bytes = value.bytes();
    while let Some(b) = bytes.next() {
        if b != b'%' {
            out.push(b);
            continue;
        }
        let high = bytes.next().and_then(hex);
        let low = bytes.next().and_then(hex);
        let (Some(high), Some(low)) = (high, low) else {
            return Err(ResourceAttributeError::BadEscape(element));
        };
        out.push(high.saturating_mul(16).saturating_add(low));
    }
    String::from_utf8(out).map_err(|_| ResourceAttributeError::NotUtf8(element))
}

const fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b.saturating_sub(b'0')),
        b'a'..=b'f' => Some(b.saturating_sub(b'a').saturating_add(10)),
        b'A'..=b'F' => Some(b.saturating_sub(b'A').saturating_add(10)),
        _ => None,
    }
}
