use brew_parser::ast::{Ast, GroupingItem, QueryBody, Select, Statement};
use brew_parser::{deparse, shape};
use brew_parser_duckdb::parse_ast;

fn selection(ast: &Ast) -> Select {
    let Statement::Query(query) = ast.statements[0] else { panic!("query") };
    let QueryBody::Select(select) = ast.query(query).body else { panic!("select") };
    ast.select(select)
}

#[test]
fn advanced_grouping_survives_deparse_and_shape_round_trips() {
    for sql in [
        "SELECT a, b, sum(v), grouping(a, b) FROM t GROUP BY ROLLUP(a, b)",
        "SELECT a FROM t GROUP BY c, ROLLUP((a, b), c)",
        "SELECT a FROM t GROUP BY GROUPING SETS ((a, b), (a), (), (a, b))",
        "SELECT a FROM t GROUP BY CUBE(a, b)",
        "SELECT count(*) FROM t GROUP BY ()",
        "SELECT a FROM t GROUP BY GROUPING SETS (ROLLUP((a, b), c), (a), ())",
        "SELECT grouping_id(a) FROM t GROUP BY ROLLUP(a)",
    ] {
        let ast = parse_ast(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let Statement::Query(query) = ast.statements[0] else { panic!("query") };
        let select = selection(&ast);
        assert!(select.group_by.is_empty());
        assert!(!select.groupings.is_empty(), "{sql}");
        let written = deparse::query(&ast, query);
        let again = parse_ast(&written).unwrap_or_else(|error| panic!("{written}: {error}"));
        let Statement::Query(other) = again.statements[0] else { panic!("query") };
        // The ordinary deparser intentionally rewrites COUNT(*) to count_star(). Check its
        // canonical form and grouping structure, rather than requiring the untouched targets.
        assert_eq!(written, deparse::query(&again, other), "{sql}");
        assert_eq!(
            deparse::groupings(&ast, select.groupings),
            deparse::groupings(&again, selection(&again).groupings),
            "{sql}",
        );
    }
}

#[test]
fn grouping_kind_and_repetitions_are_part_of_the_query_shape() {
    let queries = [
        "SELECT a FROM t GROUP BY ROLLUP(a)",
        "SELECT a FROM t GROUP BY CUBE(a)",
        "SELECT a FROM t GROUP BY GROUPING SETS ((a), (a))",
    ];
    let shapes: Vec<_> = queries
        .iter()
        .map(|sql| {
            let ast = parse_ast(sql).unwrap();
            let Statement::Query(query) = ast.statements[0] else { panic!("query") };
            shape::query(&ast, query)
        })
        .collect();
    assert_ne!(shapes[0], shapes[1]);
    assert_ne!(shapes[0], shapes[2]);
}

#[test]
fn rollup_retains_composite_items_without_turning_explicit_rows_into_tuples() {
    for (written, tuple) in
        [("(a, b)", true), ("ROW(a, b)", false), ("ROW((a, b))", false), ("TRY((a, b))", false)]
    {
        let ast = parse_ast(&format!("SELECT a FROM t GROUP BY ROLLUP({written}, c)")).unwrap();
        let root = ast.grouping_list(selection(&ast).groupings)[0];
        let GroupingItem::Rollup(children) = ast.grouping(root) else { panic!("rollup") };
        assert_eq!(ast.grouping_list(children).len(), 2);
        let first = ast.grouping(ast.grouping_list(children)[0]);
        assert_eq!(matches!(first, GroupingItem::Tuple(_)), tuple);
    }
}

#[test]
fn repeated_grouping_sets_are_retained_as_separate_instances() {
    let ast = parse_ast("SELECT a FROM t GROUP BY GROUPING SETS ((a), (a), ())").unwrap();
    let root = ast.grouping_list(selection(&ast).groupings)[0];
    let GroupingItem::Sets(children) = ast.grouping(root) else { panic!("sets") };
    assert_eq!(ast.grouping_list(children).len(), 3);
}

#[test]
fn cube_and_rollup_need_a_grouping_item() {
    for op in ["CUBE", "ROLLUP"] {
        assert!(parse_ast(&format!("SELECT count(*) FROM t GROUP BY {op}()")).is_err());
    }
}

#[test]
fn ordinary_grouping_flattens_parenthesized_keys_and_preserves_explicit_rows() {
    for (sql, count) in
        [("SELECT 1 FROM t GROUP BY (a, (b, c))", 3), ("SELECT 1 FROM t GROUP BY ROW(a, b)", 1)]
    {
        let ast = parse_ast(sql).unwrap();
        assert_eq!(ast.expr_list(selection(&ast).group_by).len(), count);
    }
}
