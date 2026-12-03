//! The rule that every plan node has a test saying whether its output carries a row id.
//!
//! `crates/brew-plan/src/rid.rs` answers, for every operator, whether a row of its output is still a
//! row of a base table. `docs/specs/graph/05-execution.md` section 5.1 says every wrong answer the graph
//! layer can produce is a row id used after the operator that invalidated it, so the answer for one
//! operator being wrong is not a slow query, it is a wrong one.
//!
//! Every built-in logical operator exported by `operators/mod.rs` must be handled and tested.
//! Extensible logical operators replaced the closed node enum, so this gate checks the built-in
//! type list directly. A concrete `logical::Type` reference in the analysis and in its tests counts;
//! a mention in a comment does not.
//!
//! The check reads rustfmt's simple module re-exports rather than adding a Rust parser dependency.

use std::path::Path;

use crate::source::body_ends_at;

/// The operators.
const NODES: &str = "crates/brew-plan/src/operators/mod.rs";

/// Where each of them has to be answered for and tested.
const RIDS: &str = "crates/brew-plan/src/rid.rs";

pub(crate) fn check(root: &Path) -> Result<(), String> {
    // The analysis is exhaustive by the compiler, and this says so rather than checking it, because
    // a variant missing from the `match` is a build failure before it is a lint failure.

    let nodes = read(root, NODES)?;
    let rids = read(root, RIDS)?;
    let variants = variants(&nodes);
    if variants.is_empty() {
        return Err(format!("found no logical operator exports in {NODES}"));
    }

    let tests = test_module(&rids);
    let analysis = rids
        .lines()
        .take(body_ends_at(&rids.lines().collect::<Vec<_>>()))
        .collect::<Vec<_>>()
        .join("\n");
    let untested =
        variants.iter().filter(|variant| !mentions(&tests, variant)).cloned().collect::<Vec<_>>();
    // A reference in a test cannot stand in for handling the operator in production analysis.
    let unanswered = variants
        .iter()
        .filter(|variant| !mentions(&analysis, variant))
        .cloned()
        .collect::<Vec<_>>();

    if untested.is_empty() && unanswered.is_empty() {
        println!(
            "each of the {} plan nodes says whether its output carries a rid, and each is tested",
            variants.len()
        );
        return Ok(());
    }
    for variant in &unanswered {
        eprintln!("  logical::{variant} is not named in {RIDS}");
    }
    for variant in &untested {
        eprintln!("  logical::{variant} has no test in {RIDS}");
    }
    eprintln!(
        "  a test constructs the node and asserts what rids_of says its output carries, which is \
         G3 exit criterion 2"
    );
    let missing = untested.len() + unanswered.len();
    Err(match missing {
        1 => "one plan node has no rid test".to_string(),
        many => format!("{many} plan nodes have no rid test"),
    })
}

fn read(root: &Path, path: &str) -> Result<String, String> {
    std::fs::read_to_string(root.join(path)).map_err(|e| format!("could not read {path}: {e}"))
}

/// Concrete built-in types exported by the logical operators module.
fn variants(text: &str) -> Vec<String> {
    // `extend` over the option rather than a `let` chain, because a chain in this position is
    // stable well past the version the msrv step still builds the workspace against.

    text.lines()
        .filter_map(|line| {
            let export = line.trim().strip_prefix("pub use ")?.strip_suffix(';')?;
            let (_, name) = export.rsplit_once("::")?;
            (name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                && name.starts_with(|c: char| c.is_ascii_uppercase()))
            .then(|| name.to_owned())
        })
        .collect()
}

/// The test module of a file, which is everything from the `#[cfg(test)]` to the end.
fn test_module(text: &str) -> String {
    let lines: Vec<&str> = text.lines().collect();
    lines[body_ends_at(&lines).min(lines.len())..].join("\n")
}

/// Whether the text names that variant as a variant, rather than as part of a longer name.
///
/// `logical::Limit` is in `logical::LimitPercent`, and a file that tested only the second would otherwise
/// look like it had tested both.
fn mentions(text: &str, variant: &str) -> bool {
    let text = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    let needle = format!("logical::{variant}");
    let mut from = 0;
    while let Some(found) = text[from..].find(&needle) {
        let at = from + found;
        from = at + needle.len();
        if !text[from..].starts_with(|next: char| next.is_ascii_alphanumeric() || next == '_') {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::{mentions, test_module, variants};

    #[test]
    fn exports_enumerate_concrete_types_without_counting_module_names_or_comments() {
        let text = "mod get;\npub use get::Get;\npub use dummy::Dummy;\n// pub use other::Wrong;\npub(crate) use hidden::Hidden;\n";
        assert_eq!(variants(text), ["Get", "Dummy"]);
        assert!(!mentions("// logical::Get is discussed here", "Get"));
    }

    #[test]
    fn a_longer_name_does_not_stand_in_for_a_shorter_one() {
        let text = "logical::LimitPercent { input }";
        assert!(mentions(text, "LimitPercent"));
        assert!(!mentions(text, "Limit"), "a prefix of a variant name is not that variant");
        assert!(mentions("logical::Limit { input }", "Limit"));
    }

    #[test]
    fn only_the_test_module_counts_as_a_test() {
        let text = "fn compute() {\n    logical::Sort { .. } => none(),\n}\n\n#[cfg(test)]\nmod \
                    tests {\n    logical::Filter { input }\n}\n";
        let tests = test_module(text);
        assert!(mentions(&tests, "Filter"));
        assert!(!mentions(&tests, "Sort"), "answering for a node is not testing it");
    }
}
