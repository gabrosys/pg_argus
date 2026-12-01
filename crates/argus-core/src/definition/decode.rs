//! From the tree of a file to its queries, as Go's decoder does it.
//!
//! The decoder walks the types of the Go implementation: a mapping of queries, which have a list
//! of mappings of columns. It does not recurse. Each node is read at most
//! once for its own place, so the time grows with the size of the tree.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use super::error::{Failure, Problem, Reason, quoted};
use super::{Column, DefinitionError, Query, QueryFile, Usage, Warning};
use crate::yaml::Node;
use crate::yaml::scalar::{Scalar, ScalarError, resolve};

const BOOLEAN: &str = "a boolean";
const NUMBER: &str = "a number";
const TEXT: &str = "text";
const LIST: &str = "a list";
const MAPPING: &str = "a mapping";

/// The key that the Go implementation's documentation has for `metric_mapping`.
const METRICS_MAPPING: &str = "metrics_mapping";

type Result<T> = std::result::Result<T, Failure>;

/// The key that has a value, for the messages. The root of a file has none.
type Key<'a> = Option<&'a str>;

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
pub(super) fn file(root: Option<&Node>) -> std::result::Result<QueryFile, DefinitionError> {
    Ok(queries(root)?)
}

fn queries(root: Option<&Node>) -> Result<QueryFile> {
    let mut file = QueryFile::default();
    let Some(root) = root else { return Ok(file) };
    for entry in entries(root, None)?.value().unwrap_or_default() {
        if let Some(query) = query(&entry, &mut file.warnings)?.entry() {
            file.queries.insert(String::from(&*entry.key), query);
        }
    }
    Ok(file)
}

fn query(entry: &Entry<'_>, warnings: &mut Vec<Warning>) -> Result<Given<Query>> {
    let keys = match entries(entry.value, Some(&entry.key))? {
        Given::Value(keys) => keys,
        Given::Null => return Ok(Given::Null),
        Given::Nothing => return Ok(Given::Nothing),
    };
    let mut errors = Errors::default();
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
        &mut errors,
    );
    let mut query = Query {
        name: errors.read(name, text),
        sql: errors.read(sql, text),
        predicate: errors.read(predicate, text),
        primary: errors.read(master, boolean) | errors.read(primary, boolean),
        run_on_server: errors.read(run_on_server, text),
        ..Query::default()
    };
    let list = errors.read(databases, items);
    let result = target_databases(list, &mut query.target_databases);
    errors.note(databases, result);
    let list = errors.read(metrics, items);
    let result = list
        .iter()
        .try_for_each(|element| columns(&entry.key, element, &mut query.columns, warnings));
    errors.note(metrics, result);
    errors.finish()?;
    Ok(Given::Value(query))
}

fn target_databases(list: &[Node], databases: &mut Vec<Arc<str>>) -> Result<()> {
    for database in list {
        databases.extend(text(database, Some("target_databases"))?.value());
    }
    Ok(())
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
    for entry in entries(element, Some("metrics"))?
        .value()
        .unwrap_or_default()
    {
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
    let keys = match entries(entry.value, Some(&entry.key))? {
        Given::Nothing => return Ok(None),
        keys => keys.value().unwrap_or_default(),
    };
    let mut errors = Errors::default();
    let [usage, description, mapping, version, name] = fields(
        &keys,
        [
            "usage",
            "description",
            "metric_mapping",
            "pg_version",
            "name",
        ],
        &mut errors,
    );
    let warning = |line, problem| Warning {
        query: Arc::clone(query),
        column: Arc::clone(&entry.key),
        line,
        problem,
    };
    let usage_text = errors.read(usage, usage_name);
    let usage_line = usage.map_or(entry.line, |field| place(field.value));
    let usage = Usage::from_text(&usage_text);
    if usage.is_none() {
        let problem = if usage_text.is_empty() {
            Problem::NoUsage
        } else {
            Problem::UnknownUsage(usage_text)
        };
        warnings.push(warning(usage_line, problem));
    }
    let mapping = match errors.get(mapping, numbers).and_then(Given::value) {
        Some(mapping) => mapping,
        None => {
            // The Go implementation does not know the key and accepts whatever it has.
            let mapping = keys.iter().rev().find(|e| &*e.key == METRICS_MAPPING);
            match mapping.map_or(Ok(Given::Null), |e| numbers(e.value, METRICS_MAPPING)) {
                Ok(mapping) => mapping.value().unwrap_or_default(),
                Err(error) => {
                    let line = mapping.map_or(entry.line, |e| e.line);
                    warnings.push(warning(line, Problem::Mapping(error.reason)));
                    BTreeMap::new()
                }
            }
        }
    };
    errors.read(version, text);
    let column = Column {
        name: Arc::clone(&entry.key),
        usage,
        description: errors.read(description, text),
        mapping,
        rename: errors.read(name, text),
    };
    errors.finish()?;
    Ok(Some(column))
}

fn numbers(node: &Node, key: &str) -> Result<Given<BTreeMap<Arc<str>, f64>>> {
    let entries = match entries(node, Some(key))? {
        Given::Value(entries) => entries,
        other => return Ok(other.map(|_| BTreeMap::new())),
    };
    let mut numbers = BTreeMap::new();
    for entry in entries {
        if let Some(number) = number(entry.value, Some(&entry.key))?.entry() {
            numbers.insert(entry.key, number);
        }
    }
    Ok(Given::Value(numbers))
}

/// A key of a mapping that a type reads, with the place of its entry.
#[derive(Clone, Copy)]
struct Field<'a> {
    /// The position among the entries: the order of the file.
    order: usize,
    name: &'static str,
    /// The line of the key.
    line: u32,
    value: &'a Node,
}

/// The error of a mapping that comes first in the file. Go decodes the keys in
/// the order of the file and stops at the first error, so the values are read
/// all, and the error that is kept is the one of the first key.
#[derive(Default)]
struct Errors(Option<(usize, Failure)>);

impl Errors {
    fn keep(&mut self, order: usize, failure: Failure) {
        if self.0.as_ref().is_none_or(|(first, _)| order < *first) {
            self.0 = Some((order, failure));
        }
    }

    /// What the field gives, or `None` when it is absent or cannot be read.
    fn get<'a, T>(
        &mut self,
        field: Option<Field<'a>>,
        read: impl FnOnce(&'a Node, &'static str) -> Result<Given<T>>,
    ) -> Option<Given<T>> {
        let field = field?;
        match read(field.value, field.name) {
            Ok(given) => Some(given),
            Err(failure) => {
                self.keep(field.order, failure);
                None
            }
        }
    }

    /// The value of a key, or the zero value.
    fn read<'a, T: Default>(
        &mut self,
        field: Option<Field<'a>>,
        read: impl FnOnce(&'a Node, Key<'_>) -> Result<Given<T>>,
    ) -> T {
        self.get(field, |node, name| read(node, Some(name)))
            .and_then(Given::value)
            .unwrap_or_default()
    }

    /// Keeps the error of a part of the value of `field`.
    fn note(&mut self, field: Option<Field<'_>>, result: Result<()>) {
        if let (Some(field), Err(failure)) = (field, result) {
            self.keep(field.order, failure);
        }
    }

    fn finish(self) -> Result<()> {
        self.0.map_or(Ok(()), |(_, failure)| Err(failure))
    }
}

/// The values of the keys that have these names. A key that is there twice,
/// the second time through an alias, is an error here: Go's decoder sets a
/// field once.
fn fields<'a, const N: usize>(
    entries: &[Entry<'a>],
    names: [&'static str; N],
    errors: &mut Errors,
) -> [Option<Field<'a>>; N] {
    let mut found: [Option<Field<'a>>; N] = [None; N];
    for (order, entry) in entries.iter().enumerate() {
        let mut slots = names.iter().zip(&mut found);
        let Some((&name, slot)) = slots.find(|(name, _)| ***name == *entry.key) else {
            continue;
        };
        let field = Field {
            order,
            name,
            line: entry.line,
            value: entry.value,
        };
        if let Some(first) = slot.replace(field) {
            errors.keep(
                order,
                Failure::at(
                    entry.line,
                    Reason::Repeated {
                        key: quoted(&entry.key),
                        first: first.line,
                    },
                ),
            );
            // The first one stays.
            *slot = Some(first);
        }
    }
    found
}

/// The meaning of a scalar where `what` is expected, and its text.
fn scalar<'a>(node: &'a Node, what: &'static str, key: Key<'_>) -> Result<(Scalar, &'a Arc<str>)> {
    let Node::Scalar {
        value,
        plain,
        tag,
        line,
        ..
    } = node
    else {
        return Err(expected(node, what, key));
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
            Err(Failure::at(*line, reason))
        }
    }
}

/// The error for a node of another type.
fn expected(node: &Node, what: &'static str, key: Key<'_>) -> Failure {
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
    Failure::at(
        node.line(),
        Reason::Expected {
            what,
            key: key.map(quoted),
            found,
        },
    )
}

/// Text: any scalar but null.
fn text(node: &Node, key: Key<'_>) -> Result<Given<Arc<str>>> {
    Ok(match scalar(node, TEXT, key)? {
        (Scalar::Null, _) => Given::Null,
        (Scalar::Binary(text), _) => Given::Value(text.into()),
        (_, text) => Given::Value(Arc::clone(text)),
    })
}

/// The text of a usage. It is a type of its own in the Go implementation, for which Go takes
/// no unknown tags and no merge keys.
fn usage_name(node: &Node, key: Key<'_>) -> Result<Given<Arc<str>>> {
    match scalar(node, TEXT, key)? {
        (Scalar::Merge, _) => Ok(Given::Nothing),
        (Scalar::Tagged, _) => Err(expected(node, TEXT, key)),
        _ => text(node, key),
    }
}

/// A boolean, or one of the words of YAML 1.1 as text, also in quotes.
fn boolean(node: &Node, key: Key<'_>) -> Result<Given<bool>> {
    Ok(match scalar(node, BOOLEAN, key)? {
        (Scalar::Null, _) => Given::Null,
        (Scalar::Merge, _) => Given::Nothing,
        (Scalar::Bool(value), _) => Given::Value(value),
        (Scalar::Text, text) => Given::Value(match &**text {
            "y" | "Y" | "yes" | "Yes" | "YES" | "on" | "On" | "ON" => true,
            "n" | "N" | "no" | "No" | "NO" | "off" | "Off" | "OFF" => false,
            _ => return Err(expected(node, BOOLEAN, key)),
        }),
        _ => return Err(expected(node, BOOLEAN, key)),
    })
}

fn number(node: &Node, key: Key<'_>) -> Result<Given<f64>> {
    match scalar(node, NUMBER, key)? {
        (Scalar::Number(value), _) => Ok(Given::Value(value)),
        (scalar, _) => no_value(scalar, node, NUMBER, key),
    }
}

/// What a scalar gives where it cannot be a value.
fn no_value<T>(scalar: Scalar, node: &Node, what: &'static str, key: Key<'_>) -> Result<Given<T>> {
    match scalar {
        Scalar::Null => Ok(Given::Null),
        Scalar::Merge => Ok(Given::Nothing),
        _ => Err(expected(node, what, key)),
    }
}

/// The nodes of a list.
fn items<'a>(node: &'a Node, key: Key<'_>) -> Result<Given<&'a [Node]>> {
    match node {
        Node::Seq { items, .. } => Ok(Given::Value(items)),
        _ => no_value(scalar(node, LIST, key)?.0, node, LIST, key),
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
fn entries<'a>(node: &'a Node, key: Key<'_>) -> Result<Given<Vec<Entry<'a>>>> {
    match node {
        Node::Map { entries, .. } => merged(entries).map(Given::Value),
        _ => no_value(scalar(node, MAPPING, key)?.0, node, MAPPING, key),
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
            let Some(text) = text(key, None)?.value() else {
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
        _ => Err(Failure::at(place(node), Reason::Merge)),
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
            return Err(Failure::at(line, Reason::Repeated { key, first }));
        }
    }
    Ok(())
}

/// The line where the document has `node`: that of the alias, when it has one.
fn place(node: &Node) -> u32 {
    node.alias().map_or(node.line(), |alias| alias.line)
}
