//! The rule that every place the engine copies a compact column out flat says why.
//!
//! `Vector::flatten` turns any form back into a plain array of values. It is a copy of the whole
//! column, it throws away whatever the encoding was buying, and it is the single most expensive
//! thing in `brew-vector`. It also exists for good reasons, which is why it is not simply deleted:
//! a caller that hands data to somebody else's format, or a test checking a fast path against a
//! slow one, genuinely cannot do better.
//!
//! The problem with a function like that is not the calls that are there. It is the calls that
//! arrive later, one at a time, each of them the shortest way to make one thing compile, none of
//! them written by somebody who was thinking about the whole. Three call sites that each say why
//! are an engine with a boundary. Thirty that nobody looked at are an engine that decodes
//! everything and cannot say where.
//!
//! So every call carries a comment saying why, the gate fails on one that does not, and
//! `brew_common::slow` counts the ones that run. The lint is the list being reviewed and the
//! counter is the list being measured, and F1 needs both, because a call site that is deliberate
//! and on the hot path is still on the hot path.
//!
//! # Telling this flatten from the other two
//!
//! `flatten` is also an iterator adapter and an `Option` method, and this workspace calls both far
//! more often than it calls the one that matters. The rule that separates them is what sits
//! directly in front of the dot. A column flatten is called on something with a name, so
//! `column.flatten()` or `self.values.flatten()`. The other two are the end of a chain, so
//! `children().into_iter().flatten()` or `slots.get(i).copied().flatten()`.
//!
//! A field can also hold a nested `Option`. The declarations in its crate and simple local
//! bindings provide evidence for that case, including a borrowed field of a locally constructed
//! struct. Ambiguous declarations and expressions this reader cannot resolve stay subject to the
//! rule. This is deliberately limited source analysis, not a replacement for Rust type checking.
//!
//! That is a heuristic, and the important part is what it does when it does not know. A receiver
//! that ends in a call this module has not been told about is neither passed nor quietly treated as
//! a column flatten: it is reported, and whoever wrote it either adds the adapter to [`ADAPTERS`]
//! or marks the line. A heuristic that guesses is a lint that stops being true without anybody
//! noticing, and this rule only has value while it is exactly true.
//!
//! # How to say it is deliberate
//!
//! A comment reading `flatten:` and then a reason, on the call itself or anywhere in the comment
//! block directly above it. Same shape as the marker `cargo xtask rowloop` uses, and for the same
//! reason: the escape hatch has to exist and it has to be a line a reviewer sees.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::source::{body_ends_at, collect, declares, without_comment, without_strings};

/// The comment that makes a call deliberate.
const MARKER: &str = "flatten:";

/// The standard library methods a chain ends in when its `flatten` is not a column flatten.
///
/// Every one of these was read off a call that is in the workspace today rather than guessed at, so
/// the list is short and grows a line at a time when somebody writes a shape it does not cover. A
/// long speculative list would defeat the point, since the value of this rule is entirely in it
/// failing on something it has not seen before.
const ADAPTERS: [&str; 12] = [
    "iter",
    "iter_mut",
    "into_iter",
    "values",
    "rows",
    "copied",
    "cloned",
    "map",
    "filter_map",
    "ok",
    "transpose",
    "then",
];

pub(crate) fn check(root: &Path) -> Result<(), String> {
    let mut files = Vec::new();
    collect(&root.join("crates"), &mut files)?;
    collect(&root.join("xtask"), &mut files)?;
    files.sort();

    let mut declarations: BTreeMap<PathBuf, Declarations> = BTreeMap::new();
    for file in &files {
        let text = std::fs::read_to_string(file)
            .map_err(|e| format!("could not read {}: {e}", file.display()))?;
        declarations.entry(crate_root(root, file)).or_default().read(&text);
    }

    let mut problems = Vec::new();
    let mut reviewed = Vec::new();
    for file in &files {
        let text = std::fs::read_to_string(file)
            .map_err(|e| format!("could not read {}: {e}", file.display()))?;
        let shown = file.strip_prefix(root).unwrap_or(file).display().to_string();
        let (found, marked) = check_one(&shown, &text, &declarations[&crate_root(root, file)]);
        problems.extend(found);
        reviewed.extend(marked);
    }

    if problems.is_empty() {
        println!("{} call sites flatten a column, and every one of them says why", reviewed.len());
        for site in &reviewed {
            println!("  {site}");
        }
        Ok(())
    } else {
        for problem in &problems {
            eprintln!("  {problem}");
        }
        eprintln!(
            "  a call that means to copy a column out flat says so in a comment reading \
             `{MARKER} <reason>`"
        );
        Err(format!("{} flatten call sites are not accounted for", problems.len()))
    }
}

/// Declarations are scoped to one crate so an unrelated crate's `Reader` is not a type alias.
fn crate_root(root: &Path, file: &Path) -> PathBuf {
    let relative = file.strip_prefix(root).expect("collected under the workspace root");
    root.join(
        relative
            .components()
            .take(if relative.starts_with("crates") { 2 } else { 1 })
            .collect::<PathBuf>(),
    )
}

/// Only named structs with one-line field types are understood. Duplicate type names are
/// ambiguous, even if their fields happen to match, and never justify an exemption.
#[derive(Default)]
struct Declarations {
    fields: BTreeMap<String, Option<BTreeMap<String, String>>>,
}

impl Declarations {
    fn read(&mut self, text: &str) {
        let lines: Vec<&str> = text.lines().collect();
        let mut structure: Option<(String, BTreeMap<String, String>)> = None;
        for raw in lines.iter().take(body_ends_at(&lines)) {
            let code = without_strings(&without_comment(raw));
            let line = code.trim();
            if let Some((name, fields)) = &mut structure {
                if line == "}" {
                    let name = name.clone();
                    let fields = std::mem::take(fields);
                    self.fields
                        .entry(name)
                        .and_modify(|entry| *entry = None)
                        .or_insert(Some(fields));
                    structure = None;
                } else if let Some((field, ty)) = line.split_once(':') {
                    let field = field.split_whitespace().last().unwrap_or_default();
                    if identifier(field) && !ty.contains('{') && ty.ends_with(',') {
                        fields
                            .insert(field.to_string(), ty.trim_end_matches(',').trim().to_string());
                    }
                }
            } else if line.ends_with('{') {
                let words: Vec<&str> = line.split_whitespace().collect();
                if let Some(at) = words.iter().position(|word| *word == "struct")
                    && let Some(name) = words.get(at + 1)
                    && identifier(name)
                {
                    structure = Some((name.to_string(), BTreeMap::new()));
                }
            }
        }
    }

    fn field(&self, ty: &str, name: &str) -> Option<String> {
        self.fields.get(ty)?.as_ref()?.get(name).cloned()
    }
}

/// A small amount of lexical type evidence, not Rust type inference. Unknown initializers shadow
/// known bindings too, and leaving a block restores the outer binding. No field-name whitelist.
struct Bindings {
    scopes: Vec<BTreeMap<String, Option<String>>>,
}

impl Default for Bindings {
    fn default() -> Self {
        Self { scopes: vec![BTreeMap::new()] }
    }
}

impl Bindings {
    fn get(&self, name: &str) -> Option<String> {
        self.scopes.iter().rev().find_map(|scope| scope.get(name)).cloned().flatten()
    }

    fn resolve(&self, expression: &str, declarations: &Declarations) -> Option<String> {
        let expression = expression.trim().trim_start_matches('&').trim();
        let expression = expression.strip_prefix("mut ").unwrap_or(expression);
        let mut path = expression.split('.');
        let mut ty = self.get(path.next()?)?;
        for field in path {
            if !identifier(field) {
                return None;
            }
            ty = declarations.field(&ty, field)?;
        }
        Some(ty)
    }

    fn assignment(
        &self,
        code: &str,
        declarations: &Declarations,
    ) -> Option<(String, Option<String>)> {
        let line = code.trim().strip_prefix("let ")?;
        let line = line.strip_prefix("mut ").unwrap_or(line);
        let (left, right) = line.split_once('=')?;
        let (name, annotation) = left
            .split_once(':')
            .map_or((left.trim(), None), |(name, ty)| (name.trim(), Some(ty.trim())));
        if !identifier(name) {
            return None;
        }
        let expression = right.trim().trim_end_matches(';').trim();
        let ty = if let Some(annotation) = annotation {
            Some(annotation.to_string())
        } else if let Some(constructor) = expression.strip_suffix('{').map(str::trim) {
            if constructor == "Self" {
                self.get("Self")
            } else if identifier(constructor) && declarations.fields.contains_key(constructor) {
                Some(constructor.to_string())
            } else {
                None
            }
        } else {
            self.resolve(expression, declarations)
        };
        Some((name.to_string(), ty))
    }

    fn advance(&mut self, code: &str, assigned: Option<(String, Option<String>)>) {
        let rebound = rebound(code);
        let local = code.trim_start().starts_with("let ");
        let opaque = opaque_scope(code);
        let visible: Vec<String> =
            self.scopes.iter().flat_map(|scope| scope.keys().cloned()).collect();
        if local {
            for name in &rebound {
                self.scopes.last_mut().expect("the file scope exists").insert(name.clone(), None);
            }
        }
        if let Some((name, ty)) = assigned {
            self.scopes.last_mut().expect("the file scope exists").insert(name, ty);
        }
        for character in code.chars() {
            match character {
                '{' => self.scopes.push(BTreeMap::new()),
                '}' if self.scopes.len() > 1 => {
                    self.scopes.pop();
                }
                _ => {}
            }
        }
        let line = code.trim();
        // Patterns and nested functions must not inherit evidence about a different binding.
        let scope = self.scopes.last_mut().expect("the file scope exists");
        if !local {
            for name in rebound {
                scope.insert(name, None);
            }
        }
        if opaque {
            for name in visible {
                if name != "Self" && name != "self" {
                    scope.insert(name, None);
                }
            }
        }
        if let Some(owner) =
            line.strip_prefix("impl ").and_then(|line| line.strip_suffix('{')).map(str::trim)
        {
            let ty = identifier(owner).then(|| owner.to_string());
            let scope = self.scopes.last_mut().expect("the file scope exists");
            scope.insert("Self".to_string(), ty.clone());
            scope.insert("self".to_string(), ty);
        }
    }
}

/// Binding patterns invalidate evidence; only resolved declarations establish a type.
fn rebound(code: &str) -> Vec<String> {
    let line = code.trim();
    let pattern = if let Some(at) = line.find("let ") {
        let rest = &line[at + 4..];
        rest.split(['=', ';']).next().unwrap_or_default().split(':').next().unwrap_or_default()
    } else if let Some(rest) = line.strip_prefix("for ") {
        rest.split(" in ").next().unwrap_or_default()
    } else {
        return Vec::new();
    };
    pattern
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|word| identifier(word) && !matches!(*word, "mut" | "ref" | "_"))
        .map(str::to_string)
        .collect()
}

fn opaque_scope(code: &str) -> bool {
    code.contains("fn ") || code.contains("=>") || code.contains('|')
}

fn identifier(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .enumerate()
            .all(|(at, c)| c == '_' || c.is_alphabetic() || at > 0 && c.is_ascii_digit())
}

/// Only plain field paths are resolved; calls, indexing and operators need the existing rule.
fn receiver(before: &str) -> &str {
    let before = before.trim_end();
    let at = before
        .char_indices()
        .rev()
        .find(|(_, c)| !c.is_alphanumeric() && *c != '_' && *c != '.')
        .map_or(0, |(at, c)| at + c.len_utf8());
    &before[at..]
}

fn nested_option(ty: &str) -> bool {
    let ty: String = ty.chars().filter(|c| !c.is_whitespace()).collect();
    fn inner(ty: &str) -> Option<&str> {
        ["Option<", "std::option::Option<", "core::option::Option<"]
            .into_iter()
            .find_map(|prefix| ty.strip_prefix(prefix)?.strip_suffix('>'))
    }
    inner(&ty).and_then(inner).is_some()
}

/// What one `.flatten()` in the text turns out to be.
#[derive(Debug, PartialEq, Eq)]
enum Kind {
    /// Called on something with a name, so it is a column being copied out.
    Column,
    /// The end of a chain this module knows, so it is the iterator or the option one.
    Standard,
    /// The end of a chain this module does not know, which is the case worth failing on.
    Unknown,
}

fn check_one(name: &str, text: &str, declarations: &Declarations) -> (Vec<String>, Vec<String>) {
    if !text.contains(".flatten()") {
        return (Vec::new(), Vec::new());
    }
    let lines: Vec<&str> = text.lines().collect();
    let mut problems = Vec::new();
    let mut reviewed = Vec::new();

    let mut bindings = Bindings::default();
    let mut previous = String::new();
    for (index, raw) in lines.iter().enumerate().take(body_ends_at(&lines)) {
        let code = without_strings(&without_comment(raw));
        let assigned = bindings.assignment(&code, declarations);
        for kind in kinds(&code, &previous, &bindings, declarations, assigned.as_ref()) {
            let at = format!("{name}:{}", index + 1);
            match kind {
                Kind::Standard => {}
                // A chain this cannot read is taken at its word when somebody has said why, which
                // is the second of the two ways out the module comment gives.
                Kind::Column | Kind::Unknown
                    if raw.contains(MARKER) || declares(&lines, index, MARKER) =>
                {
                    reviewed.push(at);
                }
                Kind::Column => {
                    problems
                        .push(format!("{at}: a column is copied out flat and nothing says why"));
                }
                Kind::Unknown => problems.push(format!(
                    "{at}: cannot tell whether this flattens a column, so it is reported rather \
                     than assumed"
                )),
            }
        }
        bindings.advance(&code, assigned);
        if !code.trim().is_empty() {
            previous.push_str(&code);
            previous.push('\n');
        }
    }
    (problems, reviewed)
}

/// What each `.flatten()` on this line is.
fn kinds(
    code: &str,
    previous: &str,
    bindings: &Bindings,
    declarations: &Declarations,
    assigned: Option<&(String, Option<String>)>,
) -> Vec<Kind> {
    let mut out = Vec::new();
    let mut rest = code;
    let mut consumed = 0;
    while let Some(at) = rest.find(".flatten()") {
        let before = format!("{previous}{}", &code[..consumed + at]);
        let kind = classify(&before);
        let receiver = receiver(&before);
        // A declaration on this line is not evidence about its own initializer, nor about a
        // second statement on the same line. Those cases remain conservative.
        let shadowed = opaque_scope(code)
            || rebound(code).iter().any(|name| receiver.split('.').next() == Some(name.as_str()))
            || assigned.is_some_and(|(name, _)| receiver.split('.').next() == Some(name.as_str()));
        let option = !shadowed
            && bindings.resolve(receiver, declarations).is_some_and(|ty| nested_option(&ty));
        out.push(if option { Kind::Standard } else { kind });
        consumed += at + ".flatten()".len();
        rest = &code[consumed..];
    }
    out
}

/// What the text in front of the dot says about which `flatten` this is.
fn classify(before: &str) -> Kind {
    let trimmed = before.trim_end();
    // `x.transpose()?.flatten()` is the option one on whatever the `?` unwrapped, so the call to
    // look at is the one in front of the `?`.
    let trimmed = trimmed.strip_suffix('?').map_or(trimmed, str::trim_end);
    if !trimmed.ends_with(')') {
        // A name, field or index is not enough to exempt a call. The caller can add declaration
        // evidence for an Option; an empty receiver is unresolved rather than silently ignored.
        return if trimmed.is_empty() { Kind::Unknown } else { Kind::Column };
    }
    // `a.b(x).flatten()`, so find the name in front of the parentheses that just closed.
    let opened = match matching(trimmed) {
        Some(at) => at,
        None => return Kind::Unknown,
    };
    let head = trimmed[..opened].trim_end();
    let called: String =
        head.chars().rev().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
    let called: String = called.chars().rev().collect();
    if ADAPTERS.contains(&called.as_str()) { Kind::Standard } else { Kind::Unknown }
}

/// Where the parenthesis that the last character closes was opened, counting only this line.
fn matching(text: &str) -> Option<usize> {
    let mut depth = 0_i32;
    for (at, character) in text.char_indices().rev() {
        match character {
            ')' => depth += 1,
            '(' => {
                depth -= 1;
                if depth == 0 {
                    return Some(at);
                }
            }
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{Declarations, Kind, classify};

    fn check_one(name: &str, text: &str) -> (Vec<String>, Vec<String>) {
        let mut declarations = Declarations::default();
        declarations.read(text);
        super::check_one(name, text, &declarations)
    }

    #[test]
    fn a_column_flatten_is_the_one_called_on_a_name() {
        assert_eq!(classify("        let flat = vector"), Kind::Column);
        assert_eq!(classify("            columns.push(column"), Kind::Column);
        assert_eq!(classify("        let chunk = self.held"), Kind::Column);
    }

    #[test]
    fn the_iterator_and_option_ones_are_the_end_of_a_chain_this_knows() {
        assert_eq!(classify("        for child in node.children().into_iter()"), Kind::Standard);
        assert_eq!(classify("        self.slots.get(index).copied()"), Kind::Standard);
        assert_eq!(classify("        if values.iter()"), Kind::Standard);
        assert_eq!(classify("    held.values()"), Kind::Standard);
        // The mutable half of the pair, which is how a loop walks the `Some` entries of a slice of
        // options in place. It is the one this list was missing.
        assert_eq!(classify("        for held in slots.iter_mut()"), Kind::Standard);
    }

    #[test]
    fn a_chain_through_a_question_mark_is_judged_by_the_call_before_it() {
        assert_eq!(classify("    let pushed = exact.map(f).transpose()?"), Kind::Standard);
        assert_eq!(classify("    (words.next()? == name).then(|| words.next())"), Kind::Standard);
        assert_eq!(classify("        let flat = decode(page)?"), Kind::Unknown);
        assert_eq!(classify("        let flat = column?"), Kind::Column);
    }

    #[test]
    fn a_marked_chain_it_cannot_read_is_taken_at_its_word() {
        let text =
            "fn f() {\n    // flatten: the reason.\n    let flat = decode(page)?.flatten()?;\n}\n";
        let (problems, reviewed) = check_one("t.rs", text);
        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!(reviewed, ["t.rs:3"]);
    }

    /// The case the rule is worth having. A chain ending in something nobody listed is not waved
    /// through, because a lint that guesses stops being true without anybody noticing.
    #[test]
    fn a_chain_ending_in_something_unlisted_is_reported_rather_than_guessed_at() {
        assert_eq!(classify("        let flat = decode(page)"), Kind::Unknown);
        let text = "fn f() {\n    let flat = decode(page).flatten()?;\n}\n";
        let (problems, reviewed) = check_one("t.rs", text);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("cannot tell"), "{problems:?}");
        assert!(reviewed.is_empty());
    }

    #[test]
    fn an_unmarked_column_flatten_fails_the_rule() {
        let text = "fn f() {\n    let flat = vector.flatten()?;\n}\n";
        let (problems, reviewed) = check_one("t.rs", text);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("nothing says why"), "{problems:?}");
        assert!(reviewed.is_empty());
    }

    #[test]
    fn the_marker_above_the_call_makes_it_reviewed_and_it_is_listed() {
        let text = "fn f() {\n    // flatten: the arrow bridge hands out plain buffers, so there\n    // is nothing compact on the far side to hand this to.\n    let flat = vector.flatten()?;\n}\n";
        let (problems, reviewed) = check_one("array.rs", text);
        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!(reviewed, ["array.rs:4"]);
    }

    #[test]
    fn the_marker_on_the_call_itself_counts_too() {
        let text = "fn f() {\n    let flat = vector.flatten()?; // flatten: a one line reason\n}\n";
        assert!(check_one("t.rs", text).0.is_empty());
    }

    #[test]
    fn the_definition_of_the_method_is_not_a_call_of_it() {
        let text = "impl Vector {\n    pub fn flatten(&self) -> Result<Self> {\n        self.copied()\n    }\n}\n";
        let (problems, reviewed) = check_one("vector.rs", text);
        assert!(problems.is_empty(), "{problems:?}");
        assert!(reviewed.is_empty());
    }

    #[test]
    fn the_test_module_is_not_checked() {
        let text = "fn f() {}\n\n#[cfg(test)]\nmod tests {\n    fn t() {\n        let flat = vector.flatten().unwrap();\n    }\n}\n";
        assert!(check_one("t.rs", text).0.is_empty());
    }

    #[test]
    fn a_string_that_holds_the_call_is_not_a_call() {
        let text = "fn f() {\n    while let Some(at) = rest.find(\".flatten()\") {}\n}\n";
        let (problems, reviewed) = check_one("t.rs", text);
        assert!(problems.is_empty(), "{problems:?}");
        assert!(reviewed.is_empty());
    }

    #[test]
    fn a_comment_describing_a_call_is_not_a_call() {
        let text = "fn f() {\n    // a caller that wrote vector.flatten() here would be copying\n    let one = 1;\n}\n";
        assert!(check_one("t.rs", text).0.is_empty());
    }

    #[test]
    fn two_on_one_line_are_two_and_are_judged_separately() {
        let text = "fn f() {\n    let both = (rows.iter().flatten(), column.flatten()?);\n}\n";
        let (problems, _) = check_one("t.rs", text);
        assert_eq!(problems.len(), 1, "the iterator one is fine and the column one is not");
        assert!(problems[0].contains("nothing says why"), "{problems:?}");
    }
    const OPTIONS: &str = "struct Options {\n    comment: Option<Option<u8>>,\n}\n";

    #[test]
    fn a_nested_option_field_is_resolved_through_a_constructor_and_a_borrow() {
        let mut declarations = Declarations::default();
        declarations.read(OPTIONS);
        let text = "struct Reader {\n    given: Options,\n}\nimpl Reader {\n    fn open() {\n        let reader = Self {\n            given: options(),\n        };\n        let given = &reader.given;\n        let comment = given.comment.flatten();\n    }\n}\n";
        declarations.read(text);
        let (problems, reviewed) = super::check_one("reader.rs", text, &declarations);
        assert!(problems.is_empty(), "{problems:?}");
        assert!(reviewed.is_empty(), "an Option call is not a reviewed column copy");
    }

    #[test]
    fn annotated_nested_options_do_not_need_copy_reasons() {
        for ty in ["Option<Option<u8>>", "std::option::Option<core::option::Option<u8>>"] {
            let text =
                format!("fn f() {{\n    let option: {ty} = None;\n    option.flatten();\n}}\n");
            assert!(check_one("t.rs", &text).0.is_empty(), "{ty}");
        }
    }

    #[test]
    fn the_same_field_name_on_a_column_is_still_checked() {
        let text = format!(
            "{OPTIONS}struct Columns {{\n    comment: Vector,\n}}\nfn f() {{\n    let given: Columns = columns();\n    given.comment.flatten();\n}}\n"
        );
        let (problems, reviewed) = check_one("t.rs", &text);
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(reviewed.is_empty());
    }

    #[test]
    fn an_unresolved_receiver_is_not_exempted_by_an_unrelated_option_field() {
        let text = format!(
            "{OPTIONS}fn f() {{\n    let given = unknown();\n    given.comment.flatten();\n}}\n"
        );
        assert_eq!(check_one("t.rs", &text).0.len(), 1);
    }

    #[test]
    fn an_unknown_shadow_does_not_inherit_an_outer_option_type() {
        for binding in ["let given = unknown();", "let (given, _) = pair();", "let given;"] {
            let text = format!(
                "{OPTIONS}fn f() {{\n    let given: Options = options();\n    {{\n        {binding}\n        given.comment.flatten();\n    }}\n    given.comment.flatten();\n}}\n"
            );
            let (problems, _) = check_one("t.rs", &text);
            assert_eq!(problems.len(), 1, "{binding}: {problems:?}");
        }
    }

    #[test]
    fn leaving_an_option_shadow_restores_the_outer_column_type() {
        let text = format!(
            "{OPTIONS}fn f() {{\n    let given: Vector = column();\n    {{\n        let given: Options = options();\n        given.comment.flatten();\n    }}\n    given.flatten();\n}}\n"
        );
        assert_eq!(check_one("t.rs", &text).0.len(), 1);
    }

    #[test]
    fn pattern_and_parameter_scopes_do_not_inherit_option_evidence() {
        for opening in [
            "if let Some(given) = next() {",
            "for given in columns {",
            "fn inner(given: Vector) {",
            "let closure = |given| {",
        ] {
            let text = format!(
                "{OPTIONS}fn f() {{\n    let given: Options = options();\n    {opening}\n        given.comment.flatten();\n    }}\n}}\n"
            );
            assert_eq!(check_one("t.rs", &text).0.len(), 1, "{opening}");
        }
    }

    #[test]
    fn ambiguous_type_names_do_not_prove_an_option_receiver() {
        let mut declarations = Declarations::default();
        declarations.read(OPTIONS);
        declarations.read(OPTIONS);
        let text =
            "fn f() {\n    let given: Options = options();\n    given.comment.flatten();\n}\n";
        assert_eq!(super::check_one("t.rs", text, &declarations).0.len(), 1);
    }

    #[test]
    fn a_column_call_on_a_continuation_line_is_not_silently_ignored() {
        let text = "fn f() {\n    let flat = column\n        .flatten()?;\n}\n";
        assert_eq!(check_one("t.rs", text).0.len(), 1);
        let text = "fn f() {\n    let flattened = rows.into_iter()\n        .flatten();\n}\n";
        assert!(check_one("t.rs", text).0.is_empty());
    }

    #[test]
    fn a_multiline_standard_call_keeps_its_receiver_context() {
        for method in ["then", "filter_map"] {
            let text = format!(
                "fn f() {{\n    let result = input\n        .{method}(|item| {{\n            work(item)\n        }})\n        .flatten();\n}}\n"
            );
            assert!(check_one("t.rs", &text).0.is_empty(), "{method}");
        }
        let text = "fn f() {\n    result.rows()\n        .flatten();\n}\n";
        assert!(check_one("t.rs", text).0.is_empty());
        let text =
            "fn f() {\n    let flat = decode(\n        page,\n    )\n        .flatten();\n}\n";
        let (problems, _) = check_one("t.rs", text);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].contains("cannot tell"));
    }

    #[test]
    fn receiver_offsets_are_bytes_even_after_unicode_source() {
        let text =
            "fn f() {\n    let 名字 = value();\n    rows.into_iter()\n        .flatten();\n}\n";
        assert!(check_one("t.rs", text).0.is_empty());
        assert_eq!(classify("let 名字 = decode(page)"), Kind::Unknown);
    }
}
