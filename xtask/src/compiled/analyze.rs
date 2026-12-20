//! Compare the Brew renderer's ANALYZE output without its live clocks. Keep slices of the
//! original text in print order. Every separator we consume is fixed by the renderer.
//! An unfamiliar layout returns None so the caller compares the original rows.

use brew_common::{Value, metrics::Split};
use brew_parser::ast::Statement;

pub(super) fn plan<'a>(sql: &str, rows: &'a [Vec<Value>]) -> Option<Vec<&'a str>> {
    let [row] = rows else { return None };
    let [Value::Varchar(key), Value::Varchar(text)] = row.as_slice() else { return None };
    if key != "analyzed_plan" {
        return None;
    }
    let ast = brew_parser_duckdb::parse_ast(sql).ok()?;
    if !matches!(ast.statements.as_slice(), [Statement::Explain { analyze: true, .. }])
        // A multiline name or literal could itself look like a measured operator line.
        || ast.strings.iter().any(|s| s.contains('\n'))
    {
        return None;
    }
    let (tree, rest) = text.split_once("\n\nPipelines\n")?;
    let (pipelines, rest) = rest.split_once("\n\nSeams\n")?;
    let (seams, totals) = rest.split_once("\n\nTotals\n")?;
    let mut parts = Vec::new();
    for line in tree.split('\n') {
        operator(line, &mut parts)?;
    }
    for line in pipelines.split('\n') {
        let (pipeline, spent) = line.rsplit_once("  [")?;
        pipeline.strip_prefix("  pipeline ")?.split_once(" waits for ")?.0.parse::<u32>().ok()?;
        let cpu = duration(spent)?.strip_prefix("wall, ")?;
        if duration(cpu)? != "cpu]" {
            return None;
        }
        parts.push(pipeline);
    }
    parts.push(seams);
    let mut rest = totals.strip_prefix("  ")?;
    for label in [
        "planning, ",
        "building the tree, ",
        "running it, ",
        "in all\n  ",
        "parsing, ",
        "binding, ",
        "rewriting, ",
        "optimizing\n  ",
    ] {
        rest = duration(rest)?.strip_prefix(label)?;
    }
    if let Some(work) = rest.strip_prefix("by kind of work: ") {
        let (work, cpu) = work.split_once("\n  ")?;
        let mut kinds = Split::default().parts().into_iter();
        for field in work.split(", ") {
            let name = duration(field)?;
            kinds.find(|(kind, _)| *kind == name)?;
            parts.push(name);
        }
        rest = cpu;
    }
    let end = duration(rest)?.strip_prefix("of cpu, ")?;
    end.split_once('\n')?.0.strip_suffix(" held at the peak")?;
    parts.push(end);
    Some(parts)
}

fn operator<'a>(line: &'a str, parts: &mut Vec<&'a str>) -> Option<()> {
    // Only the last bracket is the measurement. Everything the SQL contributed,
    // including any apparent clocks in an expression, precedes it.
    let (node, actual) = line.rsplit_once("  [")?;
    if !node.ends_with(" of the side that finishes first") {
        let (_, pipeline) = node.rsplit_once("] [pipeline ")?;
        pipeline.split_once(']')?.0.parse::<u32>().ok()?;
    }
    if matches!(actual, "applied by the scan below]" | "not measured]") {
        parts.push(line);
        return Some(());
    }
    let (rows, spent) = actual.split_once(", ")?;
    rows.strip_suffix(" rows")
        .or_else(|| rows.strip_suffix(" rows after the filter above"))?
        .parse::<u64>()
        .ok()?;
    let wall = duration(spent.strip_suffix(']')?)?;
    // A zero CPU counter omits the field. Keep the label so its presence, too,
    // has to agree, as do any following counters.
    let mut tail = wall;
    if wall != "wall" {
        let rest = wall.strip_prefix("wall, ")?;
        if rest.split(", ").next()?.ends_with(" cpu") {
            tail = duration(rest)?;
            if tail.split(", ").next()? != "cpu" {
                return None;
            }
        }
    }
    parts.extend([node, rows, tail]);
    Some(())
}

/// Consume one duration and its space, as printed by brew-logical-planner's explain/brew.rs.
fn duration(field: &str) -> Option<&str> {
    let (value, rest) = field.split_once(' ')?;
    if value == "0s" {
        return Some(rest);
    }
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let valid = if let Some(ns) = value.strip_suffix("ns") {
        digits(ns) && ns.len() <= 3
    } else {
        let number = value
            .strip_suffix("us")
            .or_else(|| value.strip_suffix("ms"))
            .or_else(|| value.strip_suffix('s'))?;
        let (whole, fraction) = number.split_once('.')?;
        digits(whole) && fraction.len() == 3 && digits(fraction)
    };
    (valid && !value.starts_with('0')).then_some(rest)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SQL: &str = "EXPLAIN ANALYZE SELECT '1.000ms wall, 23ns cpu'";
    const REPORT: &str = "\
Project ['1.000ms wall, 23ns cpu']  [rows unknown] [pipeline 0] [reference]  [1 rows, 2.345ms wall, 12ns cpu, 4 fell back, most of it cast]

Pipelines
  pipeline 0 waits for nothing, and the answer comes out of it  [0s wall, 2.345ms cpu]

Seams
  chunk.compaction = never (default)

Totals
  2.345ms planning, 2.345ms building the tree, 2.345ms running it, 2.345ms in all
  2.345ms parsing, 2.345ms binding, 2.345ms rewriting, 2.345ms optimizing
  by kind of work: 2.345ms aggregate, 2.345ms strings
  2.345ms of cpu, 4.3 MiB held at the peak

Warnings
  operator 1 (Aggregate) spilled 100.6 KiB
  2.345ms wall, 12ns cpu
";

    fn rows(text: &str) -> Vec<Vec<Value>> {
        vec![vec![Value::Varchar("analyzed_plan".into()), Value::Varchar(text.into())]]
    }

    #[test]
    fn recognizes_the_live_renderer() {
        for sql in [SQL, "/* explain */ explain (analyze, statistics) select 1;"] {
            let database = brew::Database::new();
            let result = database.query(sql).unwrap();
            let rows: Vec<_> = result.rows().collect();
            assert!(plan(sql, &rows).is_some(), "{rows:?}");
        }
    }

    #[test]
    fn only_clocks_can_change() {
        let original = rows(REPORT);
        let expected = plan(SQL, &original).unwrap();
        let (body, warnings) = REPORT.split_once("\nWarnings\n").unwrap();
        let changed = body
            .replace("2.345ms", "1.123s")
            .replace("12ns cpu", "4.567us cpu")
            .replace("0s wall", "765ns wall");
        let changed = rows(&format!("{changed}\nWarnings\n{warnings}"));
        assert_eq!(plan(SQL, &changed).unwrap(), expected);
        assert_ne!(original, changed);

        for (before, after) in [
            ("1.000ms wall", "1.101ms wall"),
            ("23ns cpu", "77ns cpu"),
            ("1 rows", "2 rows"),
            ("Project", "Sort"),
            ("4 fell back", "5 fell back"),
            ("waits for nothing", "waits for 1"),
            ("never", "always"),
            ("aggregate", "filter"),
            ("4.3 MiB", "4.4 MiB"),
            ("100.6 KiB", "100.5 KiB"),
            ("spilled", "wrote"),
            ("  2.345ms wall, 12ns cpu\n", "  3.456ms wall, 12ns cpu\n"),
        ] {
            let other = rows(&REPORT.replace(before, after));
            assert_ne!(plan(SQL, &other).unwrap(), expected, "{before}");
        }
    }

    #[test]
    fn ordinary_queries_and_unknown_layouts_keep_their_original_rows() {
        let mut original = rows(REPORT);
        for sql in [
            "SELECT 'analyzed_plan', '1.000ms wall'",
            "/* EXPLAIN ANALYZE */ SELECT 1",
            "EXPLAIN SELECT 1",
            "EXPLAIN ANALYZE SELECT 1; SELECT 2",
            "EXPLAIN ANALYZE SELECT 'line\nbreak'",
            "EXPLAIN ANALYZE",
        ] {
            assert!(plan(sql, &original).is_none(), "{sql}");
        }
        for (before, after) in [
            ("Totals", "Summary"),
            ("Pipelines", "Steps"),
            ("Seams", "Other"),
            ("12ns cpu", "twelve cpu"),
            ("2.345ms wall", "2.34ms wall"),
            ("optimizing", "planning"),
            ("strings", "unknown"),
        ] {
            assert!(plan(SQL, &rows(&REPORT.replace(before, after))).is_none(), "{before}");
        }
        assert!(plan(SQL, &rows("2.345ms wall, 12ns cpu")).is_none());
        original.push(original[0].clone());
        assert!(plan(SQL, &original).is_none());
        original.pop();
        original[0][0] = Value::Varchar("logical_plan".into());
        assert!(plan(SQL, &original).is_none());
    }
}
