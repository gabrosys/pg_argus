//! From the tree of a file to its queries, as Go's decoder does it.
//!
//! The decoder walks the types of CNPG: a mapping of queries, which have a list
//! of mappings of columns. It does not recurse. Each node is read at most
//! once for its own place, so the time grows with the size of the tree.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use super::error::{Problem, Reason, quoted};
use super::{Column, DefinitionError, Query, QueryFile, Usage, Warning};
use crate::yaml::Node;
use crate::yaml::scalar::{Scalar, ScalarError, resolve};

const BOOLEAN: &str = "a boolean";
const NUMBER: &str = "a number";
const TEXT: &str = "text";
const LIST: &str = "a list";
const MAPPING: &str = "a mapping";

/// The key that CNPG's documentation has for `metric_mapping`.
const METRICS_MAPPING: &str = "metrics_mapping";

type Result<T> = std::result::Result<T, DefinitionError>;

/// What a node gives to its place.
enum Given<T> {
    Value(T),
    /// The zero value, or no element of a list of text.
    Null,
    /// A merge key as a value: the place stays as it is.
    Nothing,
}

impl<T> Given<T> {
    fn map<U>(self, f: impl FnOnce(T) -> U) -> Given<U> {
        match self {
            Self::Value(value) => Given::Value(f(value)),
            Self::Null => Given::Null,
            Self::Nothing => Given::Nothing,
        }
    }

    fn value(self) -> Option<T> {
        match self {
            Self::Value(value) => Some(value),
            Self::Null | Self::Nothing => None,
        }
    }

    /// The value of an entry of a mapping, unless the entry has none.
    fn entry(self) -> Option<T>
    where
        T: Default,
    {
        match self {
            Self::Value(value) => Some(value),
            Self::Null => Some(T::default()),
            Self::Nothing => None,
        }
    }
}

/// Reads the queries of a file whose document is `root`.
pub(super) fn file(root: Option<&Node>) -> Result<QueryFile> {
    let mut file = QueryFile::default();
    let Some(root) = root else { return Ok(file) };
    for entry in entries(root)?.value().unwrap_or_default() {
        if let Some(query) = query(&entry, &mut file.warnings)?.entry() {
            file.queries.insert(String::from(&*entry.key), query);
        }
    }
    Ok(file)
}

fn query(entry: &Entry<'_>, warnings: &mut Vec<Warning>) -> Result<Given<Query>> {
    let keys = match entries(entry.value)? {
        Given::Value(keys) => keys,
        Given::Null => return Ok(Given::Null),
        Given::Nothing => return Ok(Given::Nothing),
    };
    let [
        sql,
        predicate,
        metrics,
        master,
        primary,
        _,
        run_on_server,
        databases,
        name,
    ] = fields(
        &keys,
        [
            "query",
            "predicate_query",
            "metrics",
            "master",
            "primary",
            "cache_seconds",
            "runonserver",
            "target_databases",
            "name",
        ],
    )?;
    let mut query = Query {
        name: field(name, text)?,
        sql: field(sql, text)?,
        predicate: field(predicate, text)?,
        primary: field(master, boolean)? | field(primary, boolean)?,
        run_on_server: field(run_on_server, text)?,
        ..Query::default()
    };
    for database in field(databases, items)? {
        query.target_databases.extend(text(database)?.value());
    }
    for element in field(metrics, items)? {
        columns(&entry.key, element, &mut query.columns, warnings)?;
    }
    Ok(Given::Value(query))
}

/// Adds the columns of an element of `metrics`.
fn columns(
    query: &Arc<str>,
    element: &Node,
    columns: &mut Vec<Column>,
    warnings: &mut Vec<Warning>,
) -> Result<()> {
    // An alias as a key can repeat a name within one element.
    let mut places: HashMap<Arc<str>, usize> = HashMap::new();
    for entry in entries(element)?.value().unwrap_or_default() {
        let Some(column) = column(query, &entry, warnings)? else {
            continue;
        };
        let place = places
            .entry(Arc::clone(&entry.key))
            .or_insert(columns.len());
        match columns.get_mut(*place) {
            Some(repeated) => *repeated = column,
            None => columns.push(column),
        }
    }
    Ok(())
}

fn column(
    query: &Arc<str>,
    entry: &Entry<'_>,
    warnings: &mut Vec<Warning>,
) -> Result<Option<Column>> {
    let keys = match entries(entry.value)? {
        Given::Nothing => return Ok(None),
        keys => keys.value().unwrap_or_default(),
    };
    let [usage, description, mapping, version, name] = fields(
        &keys,
        [
            "usage",
            "description",
            "metric_mapping",
            "pg_version",
            "name",
        ],
    )?;
    let warning = |line, problem| Warning {
        query: Arc::clone(query),
        column: Arc::clone(&entry.key),
        line,
        problem,
    };
    let usage_text = field(usage, usage_name)?;
    let usage_line = usage.map_or(entry.line, place);
    let usage = Usage::from_text(&usage_text);
    if usage.is_none() {
        let problem = if usage_text.is_empty() {
            Problem::NoUsage
        } else {
            Problem::UnknownUsage(usage_text)
        };
        warnings.push(warning(usage_line, problem));
    }
    let mapping = match mapping.map(numbers).transpose()?.and_then(Given::value) {
        Some(mapping) => mapping,
        None => {
            // CNPG does not know the key and accepts whatever it has.
            let mapping = keys.iter().rev().find(|e| &*e.key == METRICS_MAPPING);
            match mapping.map_or(Ok(Given::Null), |e| numbers(e.value)) {
                Ok(mapping) => mapping.value().unwrap_or_default(),
                Err(error) => {
                    let line = mapping.map_or(entry.line, |e| e.line);
                    warnings.push(warning(line, Problem::Mapping(error)));
                    BTreeMap::new()
                }
            }
        }
    };
    field(version, text)?;
    Ok(Some(Column {
        name: Arc::clone(&entry.key),
        usage,
        description: field(description, text)?,
        mapping,
        rename: field(name, text)?,
    }))
}

fn numbers(node: &Node) -> Result<Given<BTreeMap<Arc<str>, f64>>> {
    let entries = match entries(node)? {
        Given::Value(entries) => entries,
        other => return Ok(other.map(|_| BTreeMap::new())),
    };
    let mut numbers = BTreeMap::new();
    for entry in entries {
        if let Some(number) = number(entry.value)?.entry() {
            numbers.insert(entry.key, number);
        }
    }
    Ok(Given::Value(numbers))
}

/// The value of a key, or the zero value.
fn field<'a, T: Default>(
    node: Option<&'a Node>,
    read: impl FnOnce(&'a Node) -> Result<Given<T>>,
) -> Result<T> {
    let given = node.map(read).transpose()?;
    Ok(given.and_then(Given::value).unwrap_or_default())
}

/// The values of the keys that have these names. A key that is there twice,
/// the second time through an alias, is an error here: Go's decoder sets a
/// field once.
fn fields<'a, const N: usize>(
    entries: &[Entry<'a>],
    names: [&str; N],
) -> Result<[Option<&'a Node>; N]> {
    let mut found: [Option<&Entry<'a>>; N] = [None; N];
    for entry in entries {
        let mut slots = names.iter().zip(&mut found);
        let Some((_, slot)) = slots.find(|(name, _)| ***name == *entry.key) else {
            continue;
        };
        if let Some(first) = slot.replace(entry) {
            return Err(DefinitionError::at(
                entry.line,
                Reason::Repeated {
                    key: quoted(&entry.key),
                    first: first.line,
                },
            ));
        }
    }
    Ok(found.map(|entry| entry.map(|entry| entry.value)))
}

/// The meaning of a scalar where `what` is expected, and its text.
fn scalar<'a>(node: &'a Node, what: &'static str) -> Result<(Scalar, &'a Arc<str>)> {
    let Node::Scalar {
        value,
        plain,
        tag,
        line,
        ..
    } = node
    else {
        return Err(expected(node, what));
    };
    match resolve(value, *plain, tag.as_deref()) {
        Ok(scalar) => Ok((scalar, value)),
        Err(error) => {
            let reason = match error {
                ScalarError::Base64 => Reason::Base64,
                ScalarError::Tag => Reason::Tag {
                    text: quoted(value),
                    tag: quoted(tag.as_deref().unwrap_or_default()),
                },
            };
            Err(DefinitionError::at(*line, reason))
        }
    }
}

/// The error for a node of another type.
fn expected(node: &Node, what: &'static str) -> DefinitionError {
    let found = match node {
        Node::Scalar {
            value, tag: None, ..
        } => quoted(value),
        Node::Scalar {
            value,
            tag: Some(tag),
            ..
        } => format!("{} with the tag {}", quoted(value), quoted(tag)),
        Node::Seq { .. } => LIST.to_owned(),
        Node::Map { .. } => MAPPING.to_owned(),
    };
    DefinitionError::at(node.line(), Reason::Expected { what, found })
}

/// Text: any scalar but null.
fn text(node: &Node) -> Result<Given<Arc<str>>> {
    Ok(match scalar(node, TEXT)? {
        (Scalar::Null, _) => Given::Null,
        (Scalar::Binary(text), _) => Given::Value(text.into()),
        (_, text) => Given::Value(Arc::clone(text)),
    })
}

/// The text of a usage. It is a type of its own in CNPG, for which Go takes
/// no unknown tags and no merge keys.
fn usage_name(node: &Node) -> Result<Given<Arc<str>>> {
    match scalar(node, TEXT)? {
        (Scalar::Merge, _) => Ok(Given::Nothing),
        (Scalar::Tagged, _) => Err(expected(node, TEXT)),
        _ => text(node),
    }
}

/// A boolean, or one of the words of YAML 1.1 as text, also in quotes.
fn boolean(node: &Node) -> Result<Given<bool>> {
    Ok(match scalar(node, BOOLEAN)? {
        (Scalar::Null, _) => Given::Null,
        (Scalar::Merge, _) => Given::Nothing,
        (Scalar::Bool(value), _) => Given::Value(value),
        (Scalar::Text, text) => Given::Value(match &**text {
            "y" | "Y" | "yes" | "Yes" | "YES" | "on" | "On" | "ON" => true,
            "n" | "N" | "no" | "No" | "NO" | "off" | "Off" | "OFF" => false,
            _ => return Err(expected(node, BOOLEAN)),
        }),
        _ => return Err(expected(node, BOOLEAN)),
    })
}

fn number(node: &Node) -> Result<Given<f64>> {
    match scalar(node, NUMBER)? {
        (Scalar::Number(value), _) => Ok(Given::Value(value)),
        (scalar, _) => no_value(scalar, node, NUMBER),
    }
}

/// What a scalar gives where it cannot be a value.
fn no_value<T>(scalar: Scalar, node: &Node, what: &'static str) -> Result<Given<T>> {
    match scalar {
        Scalar::Null => Ok(Given::Null),
        Scalar::Merge => Ok(Given::Nothing),
        _ => Err(expected(node, what)),
    }
}

/// The nodes of a list.
fn items(node: &Node) -> Result<Given<&[Node]>> {
    match node {
        Node::Seq { items, .. } => Ok(Given::Value(items)),
        _ => no_value(scalar(node, LIST)?.0, node, LIST),
    }
}

/// An entry of a mapping whose key is not null.
struct Entry<'a> {
    key: Arc<str>,
    /// The line of the key.
    line: u32,
    value: &'a Node,
}

/// The entries of a mapping and of those that it merges.
fn entries(node: &Node) -> Result<Given<Vec<Entry<'_>>>> {
    match node {
        Node::Map { entries, .. } => merged(entries).map(Given::Value),
        _ => no_value(scalar(node, MAPPING)?.0, node, MAPPING),
    }
}

/// The keys and the values of a mapping.
type Pairs = [(Node, Node)];

/// The entries of `pairs` without its merge key, then those of the mappings
/// that it merges, each followed by those that it merges itself. Of mappings
/// that have the same key the first counts, with all it has under that key.
fn merged(pairs: &Pairs) -> Result<Vec<Entry<'_>>> {
    let mut entries = Vec::new();
    // The mapping that each key is from.
    let mut owners: HashMap<Arc<str>, usize> = HashMap::new();
    let mut pending = vec![pairs];
    let mut mapping: usize = 0;
    while let Some(pairs) = pending.pop() {
        check_repeated(pairs)?;
        let mut merge = None;
        for (key, value) in pairs {
            if is_merge(key) {
                // There can be several, with different texts.
                merge = Some(value);
                continue;
            }
            let Some(text) = text(key)?.value() else {
                continue;
            };
            if *owners.entry(Arc::clone(&text)).or_insert(mapping) == mapping {
                entries.push(Entry {
                    key: text,
                    line: place(key),
                    value,
                });
            }
        }
        if let Some(value) = merge {
            let first = pending.len();
            for source in sources(value) {
                pending.push(mapping_to_merge(source)?);
            }
            if let Some(sources) = pending.get_mut(first..) {
                sources.reverse();
            }
        }
        mapping = mapping.saturating_add(1);
    }
    Ok(entries)
}

/// Tells whether `key` is a merge key. An alias is not.
fn is_merge(key: &Node) -> bool {
    match key {
        Node::Scalar {
            value,
            plain,
            tag,
            alias: None,
            ..
        } => match tag.as_deref() {
            Some(tag) => tag == "!!merge",
            None => *plain && **value == *"<<",
        },
        _ => false,
    }
}

/// The nodes that the value of a merge key has to merge. A list behind an
/// alias is not taken apart.
fn sources(value: &Node) -> &[Node] {
    match value {
        Node::Seq {
            items, alias: None, ..
        } => items,
        _ => std::slice::from_ref(value),
    }
}

fn mapping_to_merge(node: &Node) -> Result<&Pairs> {
    match node {
        Node::Map { entries, .. } => Ok(entries),
        _ => Err(DefinitionError::at(place(node), Reason::Merge)),
    }
}

/// What Go compares of two keys.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum KeyId<'a> {
    Alias(&'a str),
    Scalar(&'a str),
    Seq,
    Map,
}

/// Refuses a key that repeats: one of the same kind with the same text, whatever
/// its tag. The text of an alias is its name, and collections have none.
fn check_repeated(pairs: &Pairs) -> Result<()> {
    let mut seen: HashMap<KeyId<'_>, u32> = HashMap::with_capacity(pairs.len());
    for (key, _) in pairs {
        let id = match (key.alias(), key) {
            (Some(alias), _) => KeyId::Alias(&alias.name),
            (None, Node::Scalar { value, .. }) => KeyId::Scalar(value),
            (None, Node::Seq { .. }) => KeyId::Seq,
            (None, Node::Map { .. }) => KeyId::Map,
        };
        let line = place(key);
        if let Some(first) = seen.insert(id, line) {
            let key = match id {
                KeyId::Alias(name) => quoted(&format!("*{name}")),
                KeyId::Scalar(text) => quoted(text),
                KeyId::Seq => quoted("[...]"),
                KeyId::Map => quoted("{...}"),
            };
            return Err(DefinitionError::at(line, Reason::Repeated { key, first }));
        }
    }
    Ok(())
}

/// The line where the document has `node`: that of the alias, when it has one.
fn place(node: &Node) -> u32 {
    node.alias().map_or(node.line(), |alias| alias.line)
}
