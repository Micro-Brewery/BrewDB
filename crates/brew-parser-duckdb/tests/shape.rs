use brew_common::session::IdentifierCase;

use brew_parser_duckdb::parse_ast_postgres;

fn shape(sql: &str) -> String {
    brew_parser::shape::script(&parse_ast_postgres(sql, IdentifierCase::Lower).unwrap())
}

#[test]
fn a_select_is_written_with_every_field() {
    assert_eq!(
        shape("select a as x, count(*) filter (where b > 1) from t as u (c) where a = 1"),
        "query{select{distinct: no, [column['a'] as 'x', call{['count'], [star{[], replace: [], exclude: [], rename: []}], distinct: false, filter: (column['b'] Gt number{'1'})} as -], from: [table{['t'], alias: 'u', columns: ['c']}], where: (column['a'] Eq number{'1'}), group: [], group_all: false, having: -, qualify: -}, order: [], order_all: false, limit: -, percent: false, offset: -}\n"
    );
}

#[test]
fn two_trees_of_one_text_are_written_the_same() {
    for sql in [
        "select 1 union all select 2 order by 1 limit 3",
        "with w as (select 1 as a) select a from w, w as v",
        "select sum(a order by b) over (partition by c rows between 1 preceding and current row) from t",
        "select array[1, 2], row(1, 'a'), cast(a as int4) from t",
    ] {
        assert_eq!(shape(sql), shape(sql), "{sql}");
    }
}
