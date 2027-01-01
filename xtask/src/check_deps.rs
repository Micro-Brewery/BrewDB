//! Architecture dependency guardrail validator (`cargo xtask check-deps`).
//!
//! Parses `cargo metadata --format-version 1` and enforces all 23 workspace
//! members, 5-layer strict DAG rules, 8 hard dependency guardrails, and
//! `brew-tap/client` feature isolation defined in `docs/zh/design/workspace.md`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::process::Command;

use serde::Deserialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CrateKind {
    Lib,
    Bin,
}

impl CrateKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Lib => "lib",
            Self::Bin => "bin",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct MemberSpec {
    pub(crate) name: &'static str,
    pub(crate) layer: u8,
    pub(crate) kind: CrateKind,
    pub(crate) dir_prefix: &'static str,
}

/// Authoritative 23 business workspace members from `docs/zh/design/workspace.md` Section 2.
pub(crate) const EXPECTED_MEMBERS: &[MemberSpec] = &[
    // Layer 0
    MemberSpec {
        name: "brew-common",
        layer: 0,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-vector",
        layer: 0,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-filesystem",
        layer: 0,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-runtime",
        layer: 0,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-pipeline",
        layer: 0,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    // Layer 1
    MemberSpec {
        name: "brew-ledger",
        layer: 1,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-ledger-slate",
        layer: 1,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-txn",
        layer: 1,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-vortex",
        layer: 1,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    // Layer 2
    MemberSpec {
        name: "brew-cellar",
        layer: 2,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-catalog",
        layer: 2,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    // Layer 3
    MemberSpec {
        name: "brew-expr",
        layer: 3,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-functions",
        layer: 3,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-parser",
        layer: 3,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-planner",
        layer: 3,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-exec",
        layer: 3,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-formats",
        layer: 3,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    // Layer 4
    MemberSpec {
        name: "brew-engine",
        layer: 4,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-tap",
        layer: 4,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-pgwire",
        layer: 4,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brew-server",
        layer: 4,
        kind: CrateKind::Lib,
        dir_prefix: "crates/",
    },
    MemberSpec {
        name: "brewdb",
        layer: 4,
        kind: CrateKind::Bin,
        dir_prefix: "bins/",
    },
    MemberSpec {
        name: "brewtap",
        layer: 4,
        kind: CrateKind::Bin,
        dir_prefix: "bins/",
    },
];

/// Tooling packages that live in the Cargo workspace but are excluded from the 23 business members.
const TOOLING_MEMBERS: &[&str] = &["xtask"];

/// External embedded/metadata DB crates strictly forbidden across all 23 business crates.
const BANNED_EXTERNAL_DB_CRATES: &[&str] = &[
    "rusqlite",
    "libsqlite3-sys",
    "sqlite",
    "rocksdb",
    "librocksdb-sys",
    "sled",
    "redb",
    "heed",
    "lmdb",
    "lmdb-sys",
    "libmdbx",
    "mdbx-sys",
    "duckdb",
    "libduckdb-sys",
    "fjall",
    "lsm-tree",
];

/// Network / protocol runtime crates forbidden in Layer 0 crates and `brew-vortex` (Guardrail #5).
const BANNED_NETWORK_CRATES: &[&str] = &[
    "tokio",
    "hyper",
    "tonic",
    "reqwest",
    "rustls",
    "quinn",
    "h2",
    "axum",
    "warp",
    "actix-web",
    "async-std",
    "smol",
    "postgres",
    "tokio-postgres",
    "pgwire",
];

/// Business crates permitted to transitively reach heavy external format crates (`parquet`/`csv`/`arrow*`)
/// via `brew-formats` (Guardrail #8). Only `brew-formats` may declare them as direct normal dependencies.
const TRANSITIVE_FORMAT_ALLOWED: &[&str] =
    &["brew-formats", "brew-engine", "brew-server", "brewdb"];

fn is_heavy_format_crate(name: &str) -> bool {
    matches!(name, "parquet" | "csv" | "arrow") || name.starts_with("arrow-")
}

fn is_banned_external_db(name: &str) -> bool {
    BANNED_EXTERNAL_DB_CRATES.contains(&name)
}

fn is_banned_network_crate(name: &str) -> bool {
    BANNED_NETWORK_CRATES.contains(&name)
}

#[derive(Debug, Deserialize)]
pub(crate) struct CargoMetadata {
    pub(crate) packages: Vec<Package>,
    pub(crate) workspace_members: Vec<String>,
    pub(crate) resolve: Option<Resolve>,
    #[serde(default)]
    pub(crate) workspace_root: String,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Package {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) manifest_path: String,
    #[serde(default)]
    pub(crate) targets: Vec<Target>,
    #[serde(default)]
    pub(crate) dependencies: Vec<DeclaredDependency>,
    #[serde(default)]
    pub(crate) features: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Target {
    pub(crate) kind: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct DeclaredDependency {
    pub(crate) name: String,
    pub(crate) rename: Option<String>,
    pub(crate) kind: Option<String>,
    #[serde(default = "default_true")]
    pub(crate) uses_default_features: bool,
    #[serde(default)]
    pub(crate) features: Vec<String>,
    #[serde(default)]
    pub(crate) optional: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
pub(crate) struct Resolve {
    pub(crate) nodes: Vec<ResolveNode>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ResolveNode {
    pub(crate) id: String,
    #[serde(default)]
    pub(crate) deps: Vec<NodeDep>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct NodeDep {
    pub(crate) pkg: String,
    #[serde(default)]
    pub(crate) dep_kinds: Vec<DepKindInfo>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct DepKindInfo {
    pub(crate) kind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Violation {
    pub(crate) rule: &'static str,
    pub(crate) message: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}] {}", self.rule, self.message)
    }
}

pub(crate) fn run_check_deps() -> Result<String, String> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
    let output = Command::new(cargo)
        .args(["metadata", "--format-version", "1"])
        .output()
        .map_err(|e| format!("failed to execute `cargo metadata`: {e}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!(
            "`cargo metadata --format-version 1` failed (exit {}):\n{}",
            output.status, stderr
        ));
    }

    let metadata: CargoMetadata = serde_json::from_slice(&output.stdout)
        .map_err(|e| format!("failed to parse `cargo metadata` JSON: {e}"))?;

    let violations = validate_metadata(&metadata);
    if violations.is_empty() {
        Ok(format!(
            "check-deps PASSED: {} business members verified across 5 layers (8/8 guardrails + feature isolation OK).",
            EXPECTED_MEMBERS.len()
        ))
    } else {
        let mut msg = format!(
            "check-deps FAILED with {} violation(s):\n",
            violations.len()
        );
        for (idx, v) in violations.iter().enumerate() {
            msg.push_str(&format!("  {}. {}\n", idx + 1, v));
        }
        Err(msg)
    }
}

pub(crate) fn validate_metadata(metadata: &CargoMetadata) -> Vec<Violation> {
    let mut violations = Vec::new();

    let spec_by_name: BTreeMap<&str, &MemberSpec> =
        EXPECTED_MEMBERS.iter().map(|s| (s.name, s)).collect();

    let pkg_by_id: BTreeMap<&str, &Package> = metadata
        .packages
        .iter()
        .map(|p| (p.id.as_str(), p))
        .collect();

    // 1. Validate exact 23 business workspace members, target kinds, and physical directories.
    let mut member_id_by_name: BTreeMap<&str, &str> = BTreeMap::new();
    let mut member_pkg_by_name: BTreeMap<&str, &Package> = BTreeMap::new();

    for member_id in &metadata.workspace_members {
        let Some(pkg) = pkg_by_id.get(member_id.as_str()).copied() else {
            violations.push(Violation {
                rule: "workspace-members",
                message: format!("workspace member id `{member_id}` missing from packages list"),
            });
            continue;
        };

        if TOOLING_MEMBERS.contains(&pkg.name.as_str()) {
            continue;
        }

        match spec_by_name.get(pkg.name.as_str()) {
            None => {
                violations.push(Violation {
                    rule: "workspace-members",
                    message: format!(
                        "unexpected workspace member `{}` (not in the 23 finalized BrewDB members)",
                        pkg.name
                    ),
                });
            }
            Some(spec) => {
                member_id_by_name.insert(pkg.name.as_str(), pkg.id.as_str());
                member_pkg_by_name.insert(pkg.name.as_str(), pkg);

                let expected_kind = spec.kind.as_str();
                let has_expected_target = pkg
                    .targets
                    .iter()
                    .any(|t| t.kind.iter().any(|k| k == expected_kind));
                if !has_expected_target {
                    violations.push(Violation {
                        rule: "workspace-members",
                        message: format!(
                            "member `{}` must declare a `{}` target",
                            pkg.name, expected_kind
                        ),
                    });
                }

                // Check directory prefix when workspace_root is known.
                if !metadata.workspace_root.is_empty() {
                    let norm_root = metadata.workspace_root.replace('\\', "/");
                    let norm_manifest = pkg.manifest_path.replace('\\', "/");
                    let expected_prefix = format!(
                        "{}/{}{}/",
                        norm_root.trim_end_matches('/'),
                        spec.dir_prefix,
                        pkg.name
                    );
                    if !norm_manifest.starts_with(&expected_prefix) {
                        violations.push(Violation {
                            rule: "workspace-layout",
                            message: format!(
                                "member `{}` manifest `{}` must reside under `{}{}/`",
                                pkg.name, pkg.manifest_path, spec.dir_prefix, pkg.name
                            ),
                        });
                    }
                }
            }
        }
    }

    for spec in EXPECTED_MEMBERS {
        if !member_id_by_name.contains_key(spec.name) {
            violations.push(Violation {
                rule: "workspace-members",
                message: format!(
                    "missing required Layer {} ({}) member `{}`",
                    spec.layer,
                    spec.kind.as_str(),
                    spec.name
                ),
            });
        }
    }

    // Build normal dependency adjacency map from `resolve.nodes` (pkg_id -> Vec<dep_pkg_id>).
    let mut normal_graph: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    if let Some(resolve) = &metadata.resolve {
        for node in &resolve.nodes {
            let entry = normal_graph.entry(node.id.as_str()).or_default();
            for dep in &node.deps {
                // `kind == None` denotes a normal dependency (not dev/build).
                // If `dep_kinds` is empty (synthetic or legacy), treat as normal.
                let is_normal =
                    dep.dep_kinds.is_empty() || dep.dep_kinds.iter().any(|dk| dk.kind.is_none());
                if is_normal {
                    entry.push(dep.pkg.as_str());
                }
            }
        }
    } else {
        violations.push(Violation {
            rule: "metadata",
            message: "`cargo metadata` output missing `resolve` graph".to_owned(),
        });
        return violations;
    }

    // 2. Guardrail #1: Strict DAG (no cycles) & no lower layer depending on higher layer.
    detect_cycles(
        &member_id_by_name,
        &normal_graph,
        &pkg_by_id,
        &mut violations,
    );

    for (src_name, src_id) in &member_id_by_name {
        let src_spec = spec_by_name[src_name];
        if let Some(deps) = normal_graph.get(src_id) {
            for dep_id in deps {
                if let Some(dep_pkg) = pkg_by_id.get(dep_id)
                    && let Some(dst_spec) = spec_by_name.get(dep_pkg.name.as_str())
                    && src_spec.layer < dst_spec.layer
                {
                    violations.push(Violation {
                        rule: "guardrail-1-layering",
                        message: format!(
                            "lower-layer crate `{}` (Layer {}) must not depend on higher-layer crate `{}` (Layer {})",
                            src_spec.name, src_spec.layer, dst_spec.name, dst_spec.layer
                        ),
                    });
                }
            }
        }
    }

    // Precompute transitive normal dependency crate names for each of the 23 business members.
    let mut reachable_by_member: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
    for (name, id) in &member_id_by_name {
        let reach = collect_transitive_names(id, &normal_graph, &pkg_by_id);
        reachable_by_member.insert(name, reach);
    }

    // 3. Guardrail #2: `brew-vector` and `brew-runtime` are mutually decoupled.
    if let Some(reach) = reachable_by_member.get("brew-vector")
        && reach.contains("brew-runtime")
    {
        violations.push(Violation {
            rule: "guardrail-2-vector-runtime-decoupling",
            message: "`brew-vector` must not depend on `brew-runtime` (directly or transitively)"
                .to_owned(),
        });
    }
    if let Some(reach) = reachable_by_member.get("brew-runtime")
        && reach.contains("brew-vector")
    {
        violations.push(Violation {
            rule: "guardrail-2-vector-runtime-decoupling",
            message: "`brew-runtime` must not depend on `brew-vector` (directly or transitively)"
                .to_owned(),
        });
    }

    if let Some(deps) = reachable_by_member.get("brew-filesystem") {
        for dep in deps {
            if spec_by_name.contains_key(dep.as_str()) && dep != "brew-common" {
                violations.push(Violation {
                    rule: "guardrail-3-filesystem-isolation",
                    message: format!("`brew-filesystem` cannot depend on `{dep}`"),
                });
            }
        }
    }
    // 4. Guardrail #3: keep the asynchronous Ledger contract executor-independent.
    if let Some(reach) = reachable_by_member.get("brew-ledger") {
        for dep in reach {
            if dep != "brew-common" {
                violations.push(Violation {
                    rule: "guardrail-3-ledger-isolation",
                    message: format!("brew-ledger may only depend on brew-common, found `{dep}`"),
                });
            }
            if matches!(dep.as_str(), "slatedb" | "slatedb-common") || is_banned_external_db(dep) {
                violations.push(Violation {
                    rule: "guardrail-3-ledger-no-external-db",
                    message: format!(
                        "`brew-ledger` must not depend on external metadata database crate `{dep}`"
                    ),
                });
            }
        }
    }

    // 5. Guardrail #4: `brew-cellar` no Catalog, Ledger, Txn, Layer 3/4, or heavy format dependencies.
    if let Some(reach) = reachable_by_member.get("brew-cellar") {
        for dep in reach {
            if matches!(dep.as_str(), "brew-catalog" | "brew-ledger" | "brew-txn") {
                violations.push(Violation {
                    rule: "guardrail-4-cellar-isolation",
                    message: format!("`brew-cellar` must not depend on `{dep}`"),
                });
            } else if let Some(spec) = spec_by_name.get(dep.as_str())
                && spec.layer >= 3
            {
                violations.push(Violation {
                    rule: "guardrail-4-cellar-isolation",
                    message: format!(
                        "`brew-cellar` must not depend on Layer {} crate `{dep}`",
                        spec.layer
                    ),
                });
            }
            if is_heavy_format_crate(dep) {
                violations.push(Violation {
                    rule: "guardrail-4-cellar-no-heavy-formats",
                    message: format!(
                        "`brew-cellar` must not depend on heavy external format crate `{dep}`"
                    ),
                });
            }
        }
    }

    // 6. Guardrail #5: Layer 0 crates and `brew-vortex` have zero heavy format or network/protocol deps.
    for crate_name in [
        "brew-common",
        "brew-vector",
        "brew-filesystem",
        "brew-runtime",
        "brew-pipeline",
        "brew-vortex",
    ] {
        if let Some(reach) = reachable_by_member.get(crate_name) {
            for dep in reach {
                if is_heavy_format_crate(dep) {
                    violations.push(Violation {
                        rule: "guardrail-5-core-no-heavy-formats",
                        message: format!(
                            "`{crate_name}` must not depend on heavy format crate `{dep}`"
                        ),
                    });
                }
                if is_banned_network_crate(dep) {
                    violations.push(Violation {
                        rule: "guardrail-5-core-no-network",
                        message: format!(
                            "`{crate_name}` must not depend on network/protocol crate `{dep}`"
                        ),
                    });
                }
            }
        }
    }

    // 7. Guardrail #6: `brew-tap` and `brewtap` isolated from server/engine/pgwire/runtime.
    let tap_forbidden = [
        "brew-engine",
        "brew-server",
        "brew-pgwire",
        "brew-runtime",
        "brew-pipeline",
        "brew-ledger",
        "brew-txn",
        "brew-vortex",
        "brew-cellar",
        "brew-catalog",
        "brew-expr",
        "brew-functions",
        "brew-parser",
        "brew-planner",
        "brew-exec",
        "brew-formats",
        "brewdb",
    ];
    for crate_name in ["brew-tap", "brewtap"] {
        if let Some(reach) = reachable_by_member.get(crate_name) {
            for forbidden in tap_forbidden {
                if reach.contains(forbidden) {
                    violations.push(Violation {
                        rule: "guardrail-6-client-isolation",
                        message: format!(
                            "`{crate_name}` must not depend on `{forbidden}` (directly or transitively)"
                        ),
                    });
                }
            }
        }
    }

    // 8. Guardrail #7: `brew-tap/client` feature isolation (`brew-server` OFF, `brewtap` ON).
    validate_brew_tap_feature_isolation(
        &member_pkg_by_name,
        &normal_graph,
        &pkg_by_id,
        &mut violations,
    );

    // Guardrail #8 also covers development and build declarations, including renamed crates.
    for pkg in metadata
        .packages
        .iter()
        .filter(|p| metadata.workspace_members.contains(&p.id))
    {
        for dep in &pkg.dependencies {
            if matches!(dep.name.as_str(), "slatedb" | "slatedb-common")
                && (pkg.name != "brew-ledger-slate" || dep.kind.is_some())
            {
                violations.push(Violation {
                    rule: "guardrail-8-slate-isolation",
                    message: format!(
                        "{} may not link SlateDB outside brew-ledger-slate normal dependencies",
                        pkg.name
                    ),
                });
            }
        }
    }

    // External metadata DBs and heavy format crates in production dependency trees.
    for (member_name, pkg) in &member_pkg_by_name {
        // Direct normal dependencies check for heavy format crates.
        for dep in &pkg.dependencies {
            if dep.kind.is_none()
                && is_heavy_format_crate(&dep.name)
                && *member_name != "brew-formats"
            {
                violations.push(Violation {
                    rule: "guardrail-8-heavy-formats-isolated",
                    message: format!(
                        "`{member_name}` must not directly depend on `{}` (only `brew-formats` may)",
                        dep.name
                    ),
                });
            }
        }

        // Transitive normal dependency checks.
        if let Some(reach) = reachable_by_member.get(member_name) {
            for dep in reach {
                if (matches!(dep.as_str(), "slatedb" | "slatedb-common")
                    && *member_name != "brew-ledger-slate")
                    || is_banned_external_db(dep)
                {
                    violations.push(Violation {
                        rule: "guardrail-8-no-external-db",
                        message: format!(
                            "`{member_name}` must not depend on banned external DB crate `{dep}`"
                        ),
                    });
                }
                if is_heavy_format_crate(dep) && !TRANSITIVE_FORMAT_ALLOWED.contains(member_name) {
                    violations.push(Violation {
                        rule: "guardrail-8-heavy-formats-isolated",
                        message: format!(
                            "`{member_name}` transitively depends on heavy format crate `{dep}` (only `brew-formats` and Layer 4 engine/server assemblers may)"
                        ),
                    });
                }
            }
        }
    }

    violations
}

fn detect_cycles(
    member_id_by_name: &BTreeMap<&str, &str>,
    normal_graph: &BTreeMap<&str, Vec<&str>>,
    pkg_by_id: &BTreeMap<&str, &Package>,
    violations: &mut Vec<Violation>,
) {
    // 0 = unvisited, 1 = visiting (on stack), 2 = done
    let mut state: BTreeMap<&str, u8> = BTreeMap::new();
    let mut stack: Vec<&str> = Vec::new();
    let mut reported_cycles: BTreeSet<String> = BTreeSet::new();

    fn dfs<'a>(
        node: &'a str,
        graph: &BTreeMap<&'a str, Vec<&'a str>>,
        pkg_by_id: &BTreeMap<&'a str, &'a Package>,
        state: &mut BTreeMap<&'a str, u8>,
        stack: &mut Vec<&'a str>,
        reported: &mut BTreeSet<String>,
        violations: &mut Vec<Violation>,
    ) {
        state.insert(node, 1);
        stack.push(node);

        if let Some(neighbors) = graph.get(node) {
            for &next in neighbors {
                match state.get(next).copied().unwrap_or(0) {
                    0 => dfs(next, graph, pkg_by_id, state, stack, reported, violations),
                    1 => {
                        if let Some(pos) = stack.iter().position(|&id| id == next) {
                            let cycle: Vec<&str> = stack[pos..]
                                .iter()
                                .chain(std::iter::once(&next))
                                .map(|id| pkg_by_id.get(id).map_or(*id, |p| p.name.as_str()))
                                .collect();
                            let cycle_str = cycle.join(" -> ");
                            if reported.insert(cycle_str.clone()) {
                                violations.push(Violation {
                                    rule: "guardrail-1-acyclic",
                                    message: format!("dependency cycle detected: {cycle_str}"),
                                });
                            }
                        }
                    }
                    _ => {}
                }
            }
        }

        stack.pop();
        state.insert(node, 2);
    }

    for &id in member_id_by_name.values() {
        if state.get(id).copied().unwrap_or(0) == 0 {
            dfs(
                id,
                normal_graph,
                pkg_by_id,
                &mut state,
                &mut stack,
                &mut reported_cycles,
                violations,
            );
        }
    }
}

fn collect_transitive_names(
    start_id: &str,
    normal_graph: &BTreeMap<&str, Vec<&str>>,
    pkg_by_id: &BTreeMap<&str, &Package>,
) -> BTreeSet<String> {
    let mut visited: BTreeSet<&str> = BTreeSet::new();
    let mut names: BTreeSet<String> = BTreeSet::new();
    let mut queue: VecDeque<&str> = VecDeque::new();

    if let Some(direct) = normal_graph.get(start_id) {
        for &dep in direct {
            if visited.insert(dep) {
                queue.push_back(dep);
            }
        }
    }

    while let Some(curr) = queue.pop_front() {
        if let Some(pkg) = pkg_by_id.get(curr) {
            names.insert(pkg.name.clone());
        }
        if let Some(neighbors) = normal_graph.get(curr) {
            for &next in neighbors {
                if visited.insert(next) {
                    queue.push_back(next);
                }
            }
        }
    }

    names
}

/// Validates Guardrail #7 via exact per-root feature propagation across normal dependencies.
fn validate_brew_tap_feature_isolation(
    member_pkg_by_name: &BTreeMap<&str, &Package>,
    normal_graph: &BTreeMap<&str, Vec<&str>>,
    pkg_by_id: &BTreeMap<&str, &Package>,
    violations: &mut Vec<Violation>,
) {
    let Some(brew_tap) = member_pkg_by_name.get("brew-tap").copied() else {
        return;
    };

    if !brew_tap.features.contains_key("client") {
        violations.push(Violation {
            rule: "guardrail-7-feature-isolation",
            message: "`brew-tap` must define Cargo feature `client`".to_owned(),
        });
    }

    if let Some(default_feats) = brew_tap.features.get("default")
        && default_feats.iter().any(|f| f == "client")
    {
        violations.push(Violation {
            rule: "guardrail-7-feature-isolation",
            message: "`brew-tap` default features must NOT enable `client`".to_owned(),
        });
    }

    if let Some(brew_server) = member_pkg_by_name.get("brew-server").copied() {
        let active = compute_active_features_for_root(brew_server, normal_graph, pkg_by_id);
        if active
            .get(brew_tap.id.as_str())
            .is_some_and(|feats| feats.contains("client"))
        {
            violations.push(Violation {
                rule: "guardrail-7-feature-isolation",
                message: "`brew-server` must NOT enable `brew-tap/client` feature".to_owned(),
            });
        }
    }

    if let Some(brewtap) = member_pkg_by_name.get("brewtap").copied() {
        let active = compute_active_features_for_root(brewtap, normal_graph, pkg_by_id);
        if !active
            .get(brew_tap.id.as_str())
            .is_some_and(|feats| feats.contains("client"))
        {
            violations.push(Violation {
                rule: "guardrail-7-feature-isolation",
                message: "`brewtap` MUST enable `brew-tap/client` feature".to_owned(),
            });
        }
    }
}

/// Computes the transitive set of activated Cargo features for each package reachable
/// via normal dependencies starting strictly from `root_pkg` (avoiding workspace-wide
/// feature unification artifacts).
fn compute_active_features_for_root<'a>(
    root_pkg: &'a Package,
    normal_graph: &BTreeMap<&'a str, Vec<&'a str>>,
    pkg_by_id: &BTreeMap<&'a str, &'a Package>,
) -> BTreeMap<&'a str, BTreeSet<String>> {
    let mut active_features: BTreeMap<&'a str, BTreeSet<String>> = BTreeMap::new();
    let mut visited_pkgs: BTreeSet<&'a str> = BTreeSet::new();
    let mut pkg_queue: VecDeque<&'a str> = VecDeque::new();
    let mut feat_queue: VecDeque<(&'a str, String)> = VecDeque::new();

    let enqueue_pkg =
        |pkg_id: &'a str, visited: &mut BTreeSet<&'a str>, pq: &mut VecDeque<&'a str>| {
            if visited.insert(pkg_id) {
                pq.push_back(pkg_id);
            }
        };

    let enqueue_feat = |pkg_id: &'a str,
                        feat: String,
                        active: &mut BTreeMap<&'a str, BTreeSet<String>>,
                        fq: &mut VecDeque<(&'a str, String)>| {
        if active.entry(pkg_id).or_default().insert(feat.clone()) {
            fq.push_back((pkg_id, feat));
        }
    };

    enqueue_pkg(root_pkg.id.as_str(), &mut visited_pkgs, &mut pkg_queue);
    if root_pkg.features.contains_key("default") {
        enqueue_feat(
            root_pkg.id.as_str(),
            "default".to_owned(),
            &mut active_features,
            &mut feat_queue,
        );
    }

    while !pkg_queue.is_empty() || !feat_queue.is_empty() {
        while let Some(pkg_id) = pkg_queue.pop_front() {
            let Some(pkg) = pkg_by_id.get(pkg_id).copied() else {
                continue;
            };
            let resolved_deps = normal_graph.get(pkg_id).map(Vec::as_slice).unwrap_or(&[]);

            for decl in &pkg.dependencies {
                if decl.kind.is_some() || decl.optional {
                    continue;
                }
                for &dep_id in resolved_deps {
                    let Some(dep_pkg) = pkg_by_id.get(dep_id).copied() else {
                        continue;
                    };
                    if dep_pkg.name != decl.name {
                        continue;
                    }
                    enqueue_pkg(dep_id, &mut visited_pkgs, &mut pkg_queue);
                    if decl.uses_default_features && dep_pkg.features.contains_key("default") {
                        enqueue_feat(
                            dep_id,
                            "default".to_owned(),
                            &mut active_features,
                            &mut feat_queue,
                        );
                    }
                    for feat in &decl.features {
                        enqueue_feat(dep_id, feat.clone(), &mut active_features, &mut feat_queue);
                    }
                }
            }
        }

        while let Some((pkg_id, feat_name)) = feat_queue.pop_front() {
            let Some(pkg) = pkg_by_id.get(pkg_id).copied() else {
                continue;
            };
            let Some(enables) = pkg.features.get(&feat_name) else {
                continue;
            };
            let resolved_deps = normal_graph.get(pkg_id).map(Vec::as_slice).unwrap_or(&[]);

            for spec in enables {
                if let Some((dep_key, dep_feat)) = spec.split_once('/') {
                    let dep_key = dep_key.trim_end_matches('?');
                    for decl in &pkg.dependencies {
                        if decl.kind.is_some() {
                            continue;
                        }
                        let alias = decl.rename.as_deref().unwrap_or(decl.name.as_str());
                        if alias != dep_key {
                            continue;
                        }
                        for &dep_id in resolved_deps {
                            let Some(dep_pkg) = pkg_by_id.get(dep_id).copied() else {
                                continue;
                            };
                            if dep_pkg.name != decl.name {
                                continue;
                            }
                            enqueue_pkg(dep_id, &mut visited_pkgs, &mut pkg_queue);
                            enqueue_feat(
                                dep_id,
                                dep_feat.to_owned(),
                                &mut active_features,
                                &mut feat_queue,
                            );
                        }
                    }
                } else if let Some(dep_key) = spec.strip_prefix("dep:") {
                    for decl in &pkg.dependencies {
                        let alias = decl.rename.as_deref().unwrap_or(decl.name.as_str());
                        if alias == dep_key {
                            for &dep_id in resolved_deps {
                                if pkg_by_id.get(dep_id).is_some_and(|p| p.name == decl.name) {
                                    enqueue_pkg(dep_id, &mut visited_pkgs, &mut pkg_queue);
                                }
                            }
                        }
                    }
                } else {
                    enqueue_feat(pkg_id, spec.clone(), &mut active_features, &mut feat_queue);
                }
            }
        }
    }

    active_features
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_valid_metadata() -> CargoMetadata {
        let edges: &[(&str, &[&str])] = &[
            ("brew-common", &[]),
            ("brew-vector", &["brew-common"]),
            ("brew-filesystem", &["brew-common"]),
            ("brew-runtime", &["brew-common", "brew-filesystem"]),
            (
                "brew-pipeline",
                &["brew-common", "brew-vector", "brew-runtime"],
            ),
            ("brew-ledger", &["brew-common"]),
            (
                "brew-ledger-slate",
                &["brew-common", "brew-ledger", "brew-filesystem"],
            ),
            ("brew-txn", &["brew-common", "brew-runtime"]),
            (
                "brew-vortex",
                &["brew-common", "brew-vector", "brew-runtime"],
            ),
            (
                "brew-cellar",
                &[
                    "brew-common",
                    "brew-vector",
                    "brew-runtime",
                    "brew-pipeline",
                    "brew-filesystem",
                    "brew-vortex",
                ],
            ),
            (
                "brew-catalog",
                &["brew-common", "brew-ledger", "brew-txn", "brew-cellar"],
            ),
            ("brew-expr", &["brew-common", "brew-vector"]),
            (
                "brew-functions",
                &["brew-common", "brew-vector", "brew-expr", "brew-catalog"],
            ),
            ("brew-parser", &["brew-common"]),
            (
                "brew-planner",
                &[
                    "brew-common",
                    "brew-parser",
                    "brew-expr",
                    "brew-catalog",
                    "brew-cellar",
                    "brew-txn",
                ],
            ),
            (
                "brew-exec",
                &[
                    "brew-common",
                    "brew-vector",
                    "brew-runtime",
                    "brew-pipeline",
                    "brew-cellar",
                    "brew-txn",
                    "brew-catalog",
                    "brew-expr",
                    "brew-functions",
                    "brew-planner",
                ],
            ),
            (
                "brew-formats",
                &[
                    "brew-common",
                    "brew-vector",
                    "brew-runtime",
                    "brew-pipeline",
                    "brew-vortex",
                    "brew-catalog",
                    "brew-functions",
                ],
            ),
            (
                "brew-engine",
                &[
                    "brew-common",
                    "brew-vector",
                    "brew-runtime",
                    "brew-pipeline",
                    "brew-ledger",
                    "brew-txn",
                    "brew-vortex",
                    "brew-cellar",
                    "brew-catalog",
                    "brew-expr",
                    "brew-functions",
                    "brew-parser",
                    "brew-planner",
                    "brew-exec",
                    "brew-formats",
                ],
            ),
            ("brew-tap", &["brew-common", "brew-vector"]),
            ("brew-pgwire", &["brew-common", "brew-vector"]),
            (
                "brew-server",
                &["brew-common", "brew-engine", "brew-tap", "brew-pgwire"],
            ),
            ("brewdb", &["brew-server"]),
            ("brewtap", &["brew-common", "brew-vector", "brew-tap"]),
        ];

        let edge_map: BTreeMap<&str, &[&str]> = edges.iter().copied().collect();

        let mut packages = Vec::new();
        let mut workspace_members = Vec::new();
        let mut nodes = Vec::new();

        for spec in EXPECTED_MEMBERS {
            let id = format!("{}-id", spec.name);
            workspace_members.push(id.clone());
            let deps_list = edge_map[spec.name];

            let mut features = BTreeMap::new();
            if spec.name == "brew-tap" {
                features.insert("default".to_owned(), vec![]);
                features.insert("client".to_owned(), vec![]);
            }

            let dependencies = deps_list
                .iter()
                .map(|dep_name| {
                    let dep_feats = if spec.name == "brewtap" && *dep_name == "brew-tap" {
                        vec!["client".to_owned()]
                    } else {
                        vec![]
                    };
                    DeclaredDependency {
                        name: (*dep_name).to_owned(),
                        rename: None,
                        kind: None,
                        uses_default_features: !(spec.name == "brew-server"
                            && *dep_name == "brew-tap"),
                        features: dep_feats,
                        optional: false,
                    }
                })
                .collect();

            packages.push(Package {
                id: id.clone(),
                name: spec.name.to_owned(),
                manifest_path: format!("/repo/{}{}/Cargo.toml", spec.dir_prefix, spec.name),
                targets: vec![Target {
                    kind: vec![spec.kind.as_str().to_owned()],
                }],
                dependencies,
                features,
            });

            nodes.push(ResolveNode {
                id,
                deps: deps_list
                    .iter()
                    .map(|dep_name| NodeDep {
                        pkg: format!("{dep_name}-id"),
                        dep_kinds: vec![DepKindInfo { kind: None }],
                    })
                    .collect(),
            });
        }

        CargoMetadata {
            packages,
            workspace_members,
            resolve: Some(Resolve { nodes }),
            workspace_root: "/repo".to_owned(),
        }
    }

    fn add_external_dep(meta: &mut CargoMetadata, from: &str, ext_name: &str) {
        let ext_id = format!("{ext_name}-ext-id");
        if !meta.packages.iter().any(|p| p.id == ext_id) {
            meta.packages.push(Package {
                id: ext_id.clone(),
                name: ext_name.to_owned(),
                manifest_path: format!("/cargo/{ext_name}/Cargo.toml"),
                targets: vec![Target {
                    kind: vec!["lib".to_owned()],
                }],
                dependencies: vec![],
                features: BTreeMap::new(),
            });
            meta.resolve.as_mut().unwrap().nodes.push(ResolveNode {
                id: ext_id.clone(),
                deps: vec![],
            });
        }

        let from_id = format!("{from}-id");
        meta.packages
            .iter_mut()
            .find(|p| p.id == from_id)
            .unwrap()
            .dependencies
            .push(DeclaredDependency {
                name: ext_name.to_owned(),
                rename: None,
                kind: None,
                uses_default_features: true,
                features: vec![],
                optional: false,
            });
        meta.resolve
            .as_mut()
            .unwrap()
            .nodes
            .iter_mut()
            .find(|n| n.id == from_id)
            .unwrap()
            .deps
            .push(NodeDep {
                pkg: ext_id,
                dep_kinds: vec![DepKindInfo { kind: None }],
            });
    }

    fn add_internal_dep(meta: &mut CargoMetadata, from: &str, to: &str) {
        let from_id = format!("{from}-id");
        let to_id = format!("{to}-id");
        meta.packages
            .iter_mut()
            .find(|p| p.id == from_id)
            .unwrap()
            .dependencies
            .push(DeclaredDependency {
                name: to.to_owned(),
                rename: None,
                kind: None,
                uses_default_features: true,
                features: vec![],
                optional: false,
            });
        meta.resolve
            .as_mut()
            .unwrap()
            .nodes
            .iter_mut()
            .find(|n| n.id == from_id)
            .unwrap()
            .deps
            .push(NodeDep {
                pkg: to_id,
                dep_kinds: vec![DepKindInfo { kind: None }],
            });
    }

    #[test]
    fn valid_workspace_passes_all_guardrails() {
        let meta = make_valid_metadata();
        let violations = validate_metadata(&meta);
        assert!(
            violations.is_empty(),
            "expected zero violations, got: {violations:#?}"
        );
    }

    #[test]
    fn catches_layer_inversion_and_cycle() {
        let mut meta = make_valid_metadata();
        add_internal_dep(&mut meta, "brew-common", "brew-cellar");
        let violations = validate_metadata(&meta);
        assert!(violations.iter().any(|v| v.rule == "guardrail-1-layering"));
        assert!(violations.iter().any(|v| v.rule == "guardrail-1-acyclic"));
    }

    #[test]
    fn rejects_reversed_filesystem_and_cellar_edges() {
        for (from, to, rule) in [
            (
                "brew-filesystem",
                "brew-runtime",
                "guardrail-3-filesystem-isolation",
            ),
            ("brew-cellar", "brew-ledger", "guardrail-4-cellar-isolation"),
        ] {
            let mut meta = make_valid_metadata();
            add_internal_dep(&mut meta, from, to);
            assert!(validate_metadata(&meta).iter().any(|v| v.rule == rule));
        }
    }

    #[test]
    fn rejects_cellar_depending_directly_on_txn() {
        let mut meta = make_valid_metadata();
        add_internal_dep(&mut meta, "brew-cellar", "brew-txn");
        assert!(validate_metadata(&meta).iter().any(|v| {
            v.rule == "guardrail-4-cellar-isolation" && v.message.contains("`brew-txn`")
        }));
    }

    #[test]
    fn rejects_cellar_reaching_txn_through_pipeline() {
        let mut meta = make_valid_metadata();
        add_internal_dep(&mut meta, "brew-pipeline", "brew-txn");
        assert!(validate_metadata(&meta).iter().any(|v| {
            v.rule == "guardrail-4-cellar-isolation" && v.message.contains("`brew-txn`")
        }));
    }

    #[test]
    fn catches_vector_depending_on_runtime() {
        let mut meta = make_valid_metadata();
        add_internal_dep(&mut meta, "brew-vector", "brew-runtime");
        let violations = validate_metadata(&meta);
        assert!(
            violations
                .iter()
                .any(|v| v.rule == "guardrail-2-vector-runtime-decoupling")
        );
    }

    #[test]
    fn rejects_transitive_slate_leaks() {
        let mut meta = make_valid_metadata();
        add_external_dep(&mut meta, "brew-ledger-slate", "slatedb");
        add_internal_dep(&mut meta, "brew-cellar", "brew-ledger-slate");
        assert!(
            validate_metadata(&meta).iter().any(
                |v| v.rule == "guardrail-8-no-external-db" && v.message.contains("brew-cellar")
            )
        );
    }

    #[test]
    fn confines_slate_to_backend() {
        for db in ["slatedb", "slatedb-common"] {
            for (member, kind, allowed) in [
                ("brew-ledger-slate", Some("dev"), false),
                ("brew-ledger-slate", None, true),
                ("brew-ledger-slate", Some("build"), false),
                ("brew-common", Some("dev"), false),
                ("brew-cellar", Some("build"), false),
                ("brew-engine", None, false),
            ] {
                let mut meta = make_valid_metadata();
                add_external_dep(&mut meta, member, db);
                let pkg = meta.packages.iter_mut().find(|p| p.name == member).unwrap();
                let dep = pkg.dependencies.last_mut().unwrap();
                dep.kind = kind.map(str::to_owned);
                dep.rename = Some("kv".into());
                let node = meta
                    .resolve
                    .as_mut()
                    .unwrap()
                    .nodes
                    .iter_mut()
                    .find(|n| n.id == pkg.id)
                    .unwrap();
                node.deps.last_mut().unwrap().dep_kinds[0].kind = kind.map(str::to_owned);
                let violations = validate_metadata(&meta);
                if allowed {
                    assert!(violations.is_empty(), "{violations:?}");
                } else {
                    assert!(
                        violations
                            .iter()
                            .any(|v| v.rule == "guardrail-8-slate-isolation")
                    );
                }
            }
        }
    }

    #[test]
    fn catches_ledger_runtime_dependencies() {
        let mut meta = make_valid_metadata();
        add_internal_dep(&mut meta, "brew-ledger", "brew-runtime");
        add_external_dep(&mut meta, "brew-ledger", "tokio");
        for name in ["brew-runtime", "tokio"] {
            assert!(
                validate_metadata(&meta)
                    .iter()
                    .any(|v| v.rule == "guardrail-3-ledger-isolation" && v.message.contains(name))
            );
        }
    }

    #[test]
    fn catches_ledger_external_db_and_cellar_dep() {
        let mut meta = make_valid_metadata();
        add_external_dep(&mut meta, "brew-ledger", "rusqlite");
        let violations = validate_metadata(&meta);
        assert!(
            violations
                .iter()
                .any(|v| v.rule == "guardrail-3-ledger-no-external-db")
        );
    }

    #[test]
    fn catches_cellar_depending_on_catalog_or_parquet() {
        let mut meta = make_valid_metadata();
        add_internal_dep(&mut meta, "brew-cellar", "brew-catalog");
        add_external_dep(&mut meta, "brew-cellar", "parquet");
        let violations = validate_metadata(&meta);
        assert!(
            violations
                .iter()
                .any(|v| v.rule == "guardrail-4-cellar-isolation")
        );
        assert!(
            violations
                .iter()
                .any(|v| v.rule == "guardrail-4-cellar-no-heavy-formats")
        );
    }

    #[test]
    fn catches_vortex_and_vector_heavy_or_network_deps() {
        let mut meta = make_valid_metadata();
        add_external_dep(&mut meta, "brew-vortex", "arrow-array");
        add_external_dep(&mut meta, "brew-vector", "tokio");
        let violations = validate_metadata(&meta);
        assert!(
            violations
                .iter()
                .any(|v| v.rule == "guardrail-5-core-no-heavy-formats")
        );
        assert!(
            violations
                .iter()
                .any(|v| v.rule == "guardrail-5-core-no-network")
        );
    }

    #[test]
    fn catches_brewtap_depending_on_server_or_runtime() {
        let mut meta = make_valid_metadata();
        add_internal_dep(&mut meta, "brewtap", "brew-engine");
        let violations = validate_metadata(&meta);
        assert!(
            violations
                .iter()
                .any(|v| v.rule == "guardrail-6-client-isolation")
        );
    }

    #[test]
    fn catches_brew_server_enabling_brew_tap_client_feature() {
        let mut meta = make_valid_metadata();
        let server = meta
            .packages
            .iter_mut()
            .find(|p| p.name == "brew-server")
            .unwrap();
        let tap_dep = server
            .dependencies
            .iter_mut()
            .find(|d| d.name == "brew-tap")
            .unwrap();
        tap_dep.features.push("client".to_owned());

        let violations = validate_metadata(&meta);
        assert!(violations.iter().any(
            |v| v.rule == "guardrail-7-feature-isolation" && v.message.contains("brew-server")
        ));
    }

    #[test]
    fn catches_brewtap_missing_client_feature() {
        let mut meta = make_valid_metadata();
        let cli = meta
            .packages
            .iter_mut()
            .find(|p| p.name == "brewtap")
            .unwrap();
        let tap_dep = cli
            .dependencies
            .iter_mut()
            .find(|d| d.name == "brew-tap")
            .unwrap();
        tap_dep.features.clear();

        let violations = validate_metadata(&meta);
        assert!(
            violations
                .iter()
                .any(|v| v.rule == "guardrail-7-feature-isolation"
                    && v.message.contains("brewtap"))
        );
    }

    #[test]
    fn permits_heavy_formats_only_in_brew_formats() {
        let mut meta = make_valid_metadata();
        add_external_dep(&mut meta, "brew-formats", "parquet");
        add_external_dep(&mut meta, "brew-formats", "csv");
        add_external_dep(&mut meta, "brew-formats", "arrow-array");
        let violations = validate_metadata(&meta);
        assert!(
            violations.is_empty(),
            "brew-formats should be allowed to depend on parquet/csv/arrow, got: {violations:#?}"
        );
    }
}
