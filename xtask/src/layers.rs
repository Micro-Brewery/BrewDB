//! The layer rule.
//!
//! `xtask/layers.toml` gives every crate a rank and an architectural role. This enforces:
//!
//! 1. Strict rank ordering across all workspace dependencies (`dep_rank < rank`).
//! 2. Role-level boundaries (`[forbid_roles]`) and explicit forbidden edges (`[forbid_edges]`) on
//!    production `[dependencies]`, guarded by a one-way ratchet (`[allow_legacy]`).
//! 3. Zero unused production workspace dependencies in `[dependencies]`.
//! 4. Consistency of any `pub const RANK: u8` constant with `[ranks]`.
//! 5. Language policy (`Dialect`, `Semantics`) stops at the binder.
//!
//! The parsing here is line based rather than a TOML library, because the files it reads are
//! maintained by us and stay in the shape it expects.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::source::{collect, names, without_comment, without_strings};

const POLICY_FREE_PATHS: [&str; 7] = [
    "brew-logical-planner/src/operators",
    "brew-logical-planner/src/plan",
    "brew-logical-planner/src/optimizer",
    "brew-pipeline/src",
    "brew-physical-planner/src",
    "brew-exec-vectorized/src",
    "brew-exec-compiled/src",
];
const POLICY_TYPES: [&str; 3] = ["Dialect", "Semantics", "brew_pgtypes"];

struct LayersConfig {
    ranks: BTreeMap<String, u32>,
    roles: BTreeMap<String, String>,
    forbid_roles: BTreeMap<String, BTreeSet<String>>,
    forbid_edges: BTreeMap<String, BTreeSet<String>>,
    allow_legacy: BTreeMap<String, BTreeSet<String>>,
}

pub(crate) fn check(root: &Path) -> Result<(), String> {
    let config = read_config(root)?;
    let crates_dir = root.join("crates");
    let mut problems = Vec::new();
    let mut checked = 0usize;
    let mut matched_legacy: BTreeSet<(String, String)> = BTreeSet::new();

    let mut entries: Vec<_> = std::fs::read_dir(&crates_dir)
        .map_err(|e| format!("could not read {}: {e}", crates_dir.display()))?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    entries.sort();

    for dir in entries {
        let name = dir.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_string();
        let Some(&rank) = config.ranks.get(&name) else {
            problems.push(format!("{name} has no rank in xtask/layers.toml"));
            continue;
        };
        let role = config.roles.get(&name).map(String::as_str);
        if role.is_none() {
            problems.push(format!("{name} has no role in xtask/layers.toml"));
        }

        let manifest = dir.join("Cargo.toml");
        let text = std::fs::read_to_string(&manifest)
            .map_err(|e| format!("could not read {}: {e}", manifest.display()))?;

        for dep in dependencies(&text) {
            let Some(&dep_rank) = config.ranks.get(&dep) else {
                problems.push(format!("{name} depends on {dep}, which has no rank"));
                continue;
            };
            if dep_rank >= rank {
                problems.push(format!(
                    "{name} at rank {rank} depends on {dep} at rank {dep_rank}, which is not strictly lower"
                ));
            }
        }

        let prod_deps = production_dependencies(&text);
        check_prod_boundaries(&name, role, &prod_deps, &config, &mut matched_legacy, &mut problems);
        check_unused_prod_deps(&dir, &name, &prod_deps, &mut problems)?;
        check_rank_constants(&dir, &name, rank, &mut problems)?;
        checked += 1;
    }

    for name in config.ranks.keys() {
        if !crates_dir.join(name).is_dir() {
            problems.push(format!("xtask/layers.toml ranks {name}, which is not a crate"));
        }
    }
    for name in config.roles.keys() {
        if !crates_dir.join(name).is_dir() {
            problems
                .push(format!("xtask/layers.toml assigns a role to {name}, which is not a crate"));
        }
    }

    // One-way ratchet: any [allow_legacy] entry that is no longer actually needed must be removed.
    for (crate_name, deps) in &config.allow_legacy {
        for dep in deps {
            if !matched_legacy.contains(&(crate_name.clone(), dep.clone())) {
                problems.push(format!(
                    "stale [allow_legacy] entry {crate_name} -> {dep} in xtask/layers.toml; remove it to lock in the cleanup"
                ));
            }
        }
    }

    check_language_policy(&crates_dir, &mut problems)?;

    if problems.is_empty() {
        println!(
            "the layer rule holds across {checked} crates ({} legacy ratchet edges remaining), and language policy stops at the binder",
            matched_legacy.len()
        );
        Ok(())
    } else {
        for problem in &problems {
            eprintln!("  {problem}");
        }
        Err(format!("{} layer violations", problems.len()))
    }
}

fn check_prod_boundaries(
    name: &str,
    role: Option<&str>,
    prod_deps: &[String],
    config: &LayersConfig,
    matched_legacy: &mut BTreeSet<(String, String)>,
    problems: &mut Vec<String>,
) {
    let legacy_for_crate = config.allow_legacy.get(name);
    for dep in prod_deps {
        let mut reason = None;
        if let (Some(src_role), Some(dep_role)) = (role, config.roles.get(dep).map(String::as_str))
            && config
                .forbid_roles
                .get(src_role)
                .is_some_and(|forbidden| forbidden.contains(dep_role))
        {
            reason = Some(format!(
                "{name} (role {src_role}) must not depend on {dep} (role {dep_role})"
            ));
        }
        if reason.is_none()
            && config.forbid_edges.get(name).is_some_and(|forbidden| forbidden.contains(dep))
        {
            reason = Some(format!("{name} must not depend on {dep} ([forbid_edges])"));
        }
        if let Some(why) = reason {
            if legacy_for_crate.is_some_and(|allowed| allowed.contains(dep)) {
                matched_legacy.insert((name.to_string(), dep.clone()));
            } else {
                problems.push(why);
            }
        }
    }
}

/// Every workspace crate in `[dependencies]` must be referenced at least once under `src/`.
fn check_unused_prod_deps(
    crate_dir: &Path,
    crate_name: &str,
    prod_deps: &[String],
    problems: &mut Vec<String>,
) -> Result<(), String> {
    if prod_deps.is_empty() {
        return Ok(());
    }
    let src_dir = crate_dir.join("src");
    let mut files = Vec::new();
    collect(&src_dir, &mut files)?;
    let mut used: BTreeSet<String> = BTreeSet::new();
    let expected: Vec<(String, String)> =
        prod_deps.iter().map(|dep| (dep.clone(), dep.replace('-', "_"))).collect();

    for path in files {
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("could not read {}: {e}", path.display()))?;
        for line in text.lines() {
            let code = without_strings(&without_comment(line));
            for (dep, ident) in &expected {
                if !used.contains(dep) && names(&code, ident) {
                    used.insert(dep.clone());
                }
            }
        }
        if used.len() == expected.len() {
            break;
        }
    }

    for (dep, _) in expected {
        if !used.contains(&dep) {
            problems.push(format!(
                "{crate_name} lists unused production workspace dependency {dep} in Cargo.toml"
            ));
        }
    }
    Ok(())
}

/// Any `pub const RANK: u8 = N;` inside a crate must match its rank in `xtask/layers.toml`.
fn check_rank_constants(
    crate_dir: &Path,
    crate_name: &str,
    expected_rank: u32,
    problems: &mut Vec<String>,
) -> Result<(), String> {
    let src_dir = crate_dir.join("src");
    let mut files = Vec::new();
    collect(&src_dir, &mut files)?;
    for path in files {
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("could not read {}: {e}", path.display()))?;
        for (line_no, line) in text.lines().enumerate() {
            if let Some(found) = parse_rank_const(line)
                && found != expected_rank
            {
                let rel = path.strip_prefix(crate_dir).unwrap_or(&path);
                problems.push(format!(
                    "{crate_name}/{}:{} declares RANK = {found}, but xtask/layers.toml ranks {crate_name} = {expected_rank}",
                    rel.display(),
                    line_no + 1
                ));
            }
        }
    }
    Ok(())
}

fn parse_rank_const(line: &str) -> Option<u32> {
    let rest = line.trim().strip_prefix("pub const RANK: u8 =")?;
    rest.trim().strip_suffix(';')?.trim().parse().ok()
}

/// The plan and both passes below the binder receive decisions, not the policy that made them.
fn check_language_policy(crates_dir: &Path, problems: &mut Vec<String>) -> Result<(), String> {
    for rel in POLICY_FREE_PATHS {
        let src = crates_dir.join(rel);
        let mut files = Vec::new();
        collect(&src, &mut files)?;
        files.sort();
        for path in files {
            let text = std::fs::read_to_string(&path)
                .map_err(|e| format!("could not read {}: {e}", path.display()))?;
            for (line, text) in policy_type_lines(&text) {
                let relative = path.strip_prefix(crates_dir).unwrap_or(&path);
                problems.push(format!(
                    "{}:{} names {text}, but language policy stops at the binder",
                    relative.display(),
                    line + 1
                ));
            }
        }
    }
    Ok(())
}

fn policy_type_lines(text: &str) -> Vec<(usize, &'static str)> {
    text.lines()
        .enumerate()
        .filter_map(|(line, text)| {
            let code = without_strings(&without_comment(text));
            POLICY_TYPES.iter().find(|word| names(&code, word)).map(|word| (line, *word))
        })
        .collect()
}

pub(crate) fn read_ranks(root: &Path) -> Result<BTreeMap<String, u32>, String> {
    Ok(read_config(root)?.ranks)
}

fn read_config(root: &Path) -> Result<LayersConfig, String> {
    let path = root.join("xtask/layers.toml");
    let text = std::fs::read_to_string(&path)
        .map_err(|e| format!("could not read {}: {e}", path.display()))?;
    parse_config(&text)
}

fn parse_config(text: &str) -> Result<LayersConfig, String> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Section {
        None,
        Ranks,
        Roles,
        ForbidRoles,
        ForbidEdges,
        AllowLegacy,
    }

    let mut config = LayersConfig {
        ranks: BTreeMap::new(),
        roles: BTreeMap::new(),
        forbid_roles: BTreeMap::new(),
        forbid_edges: BTreeMap::new(),
        allow_legacy: BTreeMap::new(),
    };
    let mut section = Section::None;

    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with('[') {
            section = match line {
                "[ranks]" => Section::Ranks,
                "[roles]" => Section::Roles,
                "[forbid_roles]" => Section::ForbidRoles,
                "[forbid_edges]" => Section::ForbidEdges,
                "[allow_legacy]" => Section::AllowLegacy,
                other => return Err(format!("layers.toml has unknown section: {other}")),
            };
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            return Err(format!("layers.toml has a malformed line: {line}"));
        };
        let key = key.trim().to_string();
        let value = value.trim();
        match section {
            Section::None => {
                return Err(format!("layers.toml has entry outside any section: {line}"));
            }
            Section::Ranks => {
                let rank: u32 = value
                    .parse()
                    .map_err(|_| format!("layers.toml gives {key} a rank that is not a number"))?;
                config.ranks.insert(key, rank);
            }
            Section::Roles => {
                config.roles.insert(key, value.to_string());
            }
            Section::ForbidRoles => {
                let entry = config.forbid_roles.entry(key).or_default();
                for item in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    entry.insert(item.to_string());
                }
            }
            Section::ForbidEdges => {
                let entry = config.forbid_edges.entry(key).or_default();
                for item in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    entry.insert(item.to_string());
                }
            }
            Section::AllowLegacy => {
                let entry = config.allow_legacy.entry(key).or_default();
                for item in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    entry.insert(item.to_string());
                }
            }
        }
    }
    Ok(config)
}

/// All workspace crates a manifest depends on (production, dev, and build).
pub(crate) fn dependencies(manifest: &str) -> Vec<String> {
    parse_manifest_deps(manifest, true)
}

/// Production workspace crates listed under `[dependencies]` (including target-specific
/// `[target.'...'.dependencies]`, excluding `dev-dependencies` and `build-dependencies`).
pub(crate) fn production_dependencies(manifest: &str) -> Vec<String> {
    parse_manifest_deps(manifest, false)
}

fn parse_manifest_deps(manifest: &str, include_dev_and_build: bool) -> Vec<String> {
    let mut deps = Vec::new();
    let mut inside = false;
    for line in manifest.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            inside = if include_dev_and_build {
                line.ends_with("dependencies]")
            } else {
                line == "[dependencies]"
                    || (line.starts_with("[target.") && line.ends_with(".dependencies]"))
            };
            continue;
        }
        if !inside || line.is_empty() || line.starts_with('#') {
            continue;
        }
        let name = line.split(['=', '.']).next().unwrap_or_default().trim();
        if (name == "brew" || name.starts_with("brew-")) && !deps.iter().any(|d| d == name) {
            deps.push(name.to_string());
        }
    }
    deps
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{
        check_prod_boundaries, parse_config, parse_rank_const, policy_type_lines,
        production_dependencies,
    };

    #[test]
    fn language_policy_types_are_code_and_not_prose_or_longer_names() {
        let text = "use brew_common::Semantics;\nuse brew_parser::Dialect;\n// Dialect in prose is fine\nlet s = \"Semantics\";\nstruct QuerySemantics;\n";
        assert_eq!(policy_type_lines(text), vec![(0, "Semantics"), (1, "Dialect")]);
    }

    #[test]
    fn production_dependencies_skips_dev_and_build_sections() {
        let manifest = r#"
[dependencies]
brew-common.workspace = true
brew-storage.workspace = true

[dev-dependencies]
brew-storage-native.workspace = true

[build-dependencies]
brew-parser.workspace = true
"#;
        assert_eq!(production_dependencies(manifest), vec!["brew-common", "brew-storage"]);
    }

    #[test]
    fn role_boundaries_block_new_leaks_and_track_legacy_ratchet() {
        let cfg = parse_config(
            r#"
[ranks]
brew-common = 0
brew-storage-native = 4
brew-exec-vectorized = 13
[roles]
brew-common = foundation
brew-storage-native = storage-impl
brew-exec-vectorized = core
[forbid_roles]
core = storage-impl
[allow_legacy]
brew-exec-vectorized = brew-storage-native
"#,
        )
        .expect("valid config");

        let mut matched = BTreeSet::new();
        let mut problems = Vec::new();
        check_prod_boundaries(
            "brew-exec-vectorized",
            Some("core"),
            &["brew-common".into(), "brew-storage-native".into()],
            &cfg,
            &mut matched,
            &mut problems,
        );
        assert!(problems.is_empty());
        assert!(matched.contains(&("brew-exec-vectorized".into(), "brew-storage-native".into())));

        // Without legacy allowlist, the same edge is rejected.
        let mut strict = cfg;
        strict.allow_legacy.clear();
        check_prod_boundaries(
            "brew-exec-vectorized",
            Some("core"),
            &["brew-storage-native".into()],
            &strict,
            &mut matched,
            &mut problems,
        );
        assert_eq!(problems.len(), 1);
    }

    #[test]
    fn rank_const_parser_matches_exact_declarations() {
        assert_eq!(parse_rank_const("pub const RANK: u8 = 19;"), Some(19));
        assert_eq!(parse_rank_const("  pub const RANK: u8 = 4;  "), Some(4));
        assert_eq!(parse_rank_const("// pub const RANK: u8 = 15;"), None);
    }
}
