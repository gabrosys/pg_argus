//! The CNPG default queries (design section 13.3): `data.queries` of
//! `config/manager/default-monitoring.yaml` in the checkout named by
//! `CNPG_REPO`, at the target commit.

use std::path::Path;
use std::process::Command;

use argus_core::yaml::{self, Node};

/// The file that pins the target commit, `CNPG_COMMIT=<sha>`: the commit of
/// the conformance fixtures, which is the commit that pg_argus matches.
pub const COMMIT_FILE: &str = "tools/cnpg-fixtures/commits.env";

/// The ConfigMap in the CNPG checkout.
pub const CONFIG_MAP: &str = "config/manager/default-monitoring.yaml";

/// The target commit, from `CNPG_COMMIT=` of `text`, the content of
/// [`COMMIT_FILE`].
pub fn commit(text: &str) -> Result<&str, String> {
    text.lines()
        .find_map(|line| line.strip_prefix("CNPG_COMMIT="))
        .map(str::trim)
        .filter(|sha| !sha.is_empty())
        .ok_or_else(|| format!("{COMMIT_FILE}: no CNPG_COMMIT= line"))
}

/// The ConfigMap at `commit` in the checkout `repo`.
pub fn config_map(repo: &Path, commit: &str) -> Result<Vec<u8>, String> {
    let object = format!("{commit}:{CONFIG_MAP}");
    let output = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(["show", &object])
        .output()
        .map_err(|err| format!("git: {err}"))?;
    if !output.status.success() {
        return Err(format!(
            "git -C {} show {object}: {}; CNPG_REPO must be a cloudnative-pg checkout that has commit {commit}",
            repo.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(output.stdout)
}

/// The text of `key` in the mapping `node`.
fn get<'a>(node: &'a Node, key: &str) -> Option<&'a Node> {
    let Node::Map { entries, .. } = node else {
        return None;
    };
    entries.iter().find_map(|(name, value)| match name {
        Node::Scalar { value: name, .. } if &**name == key => Some(value),
        _ => None,
    })
}

/// `data.queries` of the ConfigMap `text`.
pub fn queries(text: &[u8]) -> Result<String, String> {
    let root = yaml::parse(text)
        .map_err(|err| format!("{CONFIG_MAP}: {err}"))?
        .ok_or_else(|| format!("{CONFIG_MAP}: no document"))?;
    match get(&root, "data").and_then(|data| get(data, "queries")) {
        Some(Node::Scalar { value, .. }) if !value.trim().is_empty() => Ok(value.to_string()),
        _ => Err(format!("{CONFIG_MAP}: no data.queries text")),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "a test reports a failure by panicking")]

    use super::*;

    #[test]
    fn data_queries_extracted() {
        let map = b"---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: default-monitoring\ndata:\n  queries: |\n    backends:\n      query: SELECT 1 AS one\n";
        assert_eq!(
            queries(map).unwrap(),
            "backends:\n  query: SELECT 1 AS one\n"
        );
        for bad in [&b"data:\n  other: x\n"[..], b"kind: ConfigMap\n", b""] {
            let err = queries(bad).unwrap_err();
            assert!(err.contains(CONFIG_MAP), "{err}");
        }
    }

    #[test]
    fn commit_of_the_fixtures() {
        let root = crate::workspace_root().unwrap();
        let text = std::fs::read_to_string(root.join(COMMIT_FILE)).unwrap();
        assert!(commit(&text).unwrap().starts_with("1a61c1ac"));
        assert!(commit("OTHER=1\n").is_err());
    }
}
