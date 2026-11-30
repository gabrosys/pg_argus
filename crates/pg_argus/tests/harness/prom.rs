//! A reader of the Prometheus text format 0.0.4 as CNPG's endpoint writes it:
//! `# TYPE` lines, samples with or without a timestamp (CNPG writes none). No
//! maintained crate for it is in the lock file.
#![allow(dead_code, reason = "each test binary uses a part of it")]

use std::collections::BTreeMap;

/// One sample: the metric name, its labels in the order written, its value and
/// its timestamp in milliseconds, if written.
#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    pub name: String,
    pub labels: Vec<(String, String)>,
    pub value: f64,
    pub timestamp: Option<i64>,
}

/// The samples and the `# TYPE` of each metric name.
#[derive(Debug, Clone, Default)]
pub struct Scrape {
    pub types: BTreeMap<String, String>,
    pub samples: Vec<Sample>,
}

pub fn parse(text: &str) -> Result<Scrape, String> {
    let mut out = Scrape::default();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest.split_once(' ').ok_or(line)?;
            out.types.insert(name.to_owned(), kind.trim().to_owned());
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        out.samples
            .push(sample(line).ok_or_else(|| format!("unreadable sample: {line}"))?);
    }
    Ok(out)
}

fn sample(line: &str) -> Option<Sample> {
    let end = line.find(['{', ' ']).unwrap_or(line.len());
    let (name, mut rest) = line.split_at(end);
    let mut labels = Vec::new();
    if let Some(inner) = rest.strip_prefix('{') {
        rest = inner;
        loop {
            rest = rest.trim_start_matches([',', ' ']);
            if let Some(after) = rest.strip_prefix('}') {
                rest = after;
                break;
            }
            let (key, after) = rest.split_once("=\"")?;
            let mut value = String::new();
            let mut chars = after.char_indices();
            let close = loop {
                match chars.next()? {
                    (i, '"') => break i,
                    (_, '\\') => match chars.next()?.1 {
                        'n' => value.push('\n'),
                        other => value.push(other),
                    },
                    (_, c) => value.push(c),
                }
            };
            labels.push((key.trim().to_owned(), value));
            rest = after.get(close + 1..)?;
        }
    }
    let mut fields = rest.split_whitespace();
    let value = match fields.next()? {
        "+Inf" => f64::INFINITY,
        "-Inf" => f64::NEG_INFINITY,
        // Rust's parser takes "NaN" as Prometheus writes it.
        number => number.parse().ok()?,
    };
    let timestamp = fields.next().map(str::parse).transpose().ok()?;
    if fields.next().is_some() {
        return None;
    }
    Some(Sample {
        name: name.to_owned(),
        labels,
        value,
        timestamp,
    })
}
