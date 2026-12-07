use brew_parser::deparse::{create_view, prepared};
use brew_parser::ast::Statement;
use brew_parser_duckdb::parse_ast;

/// The whole statement, deparsed.
fn whole(sql: &str) -> String {
    let ast = parse_ast(sql).unwrap_or_else(|error| panic!("{sql} should parse: {error}"));
    let Statement::CreateView(index) = ast.statements[0] else {
        panic!("that was not a create view");
    };
    let written = ast.name(ast.create_view(index).name).collect::<Vec<_>>();
    let schema = if written.len() > 1 { written[written.len() - 2] } else { "main" };
    create_view(&ast, index, schema)
}

/// Just the body, which is what most of these are about.
fn body(query: &str) -> String {
    let written = whole(&format!("CREATE VIEW v AS {query}"));
    written
        .strip_prefix("CREATE VIEW v AS ")
        .and_then(|rest| rest.strip_suffix(';'))
        .expect("the statement wrapper is there")
        .to_string()
}

/// A statement as `duckdb_prepared_statements()` reports it.
fn held(sql: &str) -> String {
    let ast = parse_ast(sql).unwrap_or_else(|error| panic!("{sql} should parse: {error}"));
    prepared(&ast, sql)
}

/// Every one of these is what the pin answered for the same statement.
#[test]
fn a_prepared_insert_is_written_the_way_the_pin_writes_it() {
    assert_eq!(held("insert into tbl values ('test')"), "INSERT INTO tbl (VALUES ('test'))");
    assert_eq!(
        held("insert into tbl (b, a) values (1, 'x'), (2, 'y')"),
        "INSERT INTO tbl (b, a) (VALUES (1, 'x'), (2, 'y'))"
    );
    assert_eq!(held("insert into tbl default values"), "INSERT INTO tbl DEFAULT VALUES");
    assert_eq!(
        held("insert or replace into tbl values ('a', 1)"),
        "INSERT OR REPLACE INTO tbl (VALUES ('a', 1))"
    );
    assert_eq!(
        held("insert or ignore into tbl values ('a', 1)"),
        "INSERT INTO tbl (VALUES ('a', 1)) ON CONFLICT  DO NOTHING"
    );
    assert_eq!(
        held("insert into tbl values ('a', 1) on conflict (b) do nothing"),
        "INSERT INTO tbl (VALUES ('a', 1)) ON CONFLICT (b ) DO NOTHING"
    );
    assert_eq!(held("insert into main.tbl select 1"), "INSERT INTO main.tbl SELECT 1");
    assert_eq!(
        held(r#"insert into tbl values ('a', 1) returning b + 1, a as "X y""#),
        r#"INSERT INTO tbl (VALUES ('a', 1)) RETURNING (b + 1), a AS "X y""#
    );
    assert_eq!(
        held("insert into tbl values ('a', 1) returning *"),
        "INSERT INTO tbl (VALUES ('a', 1)) RETURNING *"
    );
}

#[test]
fn a_prepared_query_is_written_back_out_and_the_rest_is_kept_as_written() {
    assert_eq!(held("select 42;"), "SELECT 42");
    assert_eq!(held("select 21, $1, $2"), "SELECT 21, $1, $2");
    assert_eq!(held("select $name, $other_name"), "SELECT $name, $other_name");
    assert_eq!(held("select ?"), "SELECT $1");
    assert_eq!(held("delete from tbl where b = 1;  "), "delete from tbl where b = 1");
}

#[test]
fn a_statement_loses_its_qualification_and_its_or_replace() {
    assert_eq!(whole("CREATE VIEW main.v AS SELECT 1"), "CREATE VIEW v AS SELECT 1;");
    assert_eq!(whole("CREATE OR REPLACE VIEW v AS SELECT 1"), "CREATE VIEW v AS SELECT 1;");
    assert_eq!(whole("CREATE VIEW IF NOT EXISTS v AS SELECT 1"), "CREATE VIEW v AS SELECT 1;");
    assert_eq!(whole("CREATE TEMP VIEW v AS SELECT 1"), "CREATE TEMP VIEW v AS SELECT 1;");
    assert_eq!(whole("CREATE VIEW s.v AS SELECT 1"), "CREATE VIEW s.v AS SELECT 1;");
    assert_eq!(
        whole(r#"CREATE VIEW "Odd S".v AS SELECT 1"#),
        r#"CREATE VIEW "Odd S".v AS SELECT 1;"#
    );
}

/// A space before the parenthesis here, and none in a `CREATE TABLE`. Both measured.
#[test]
fn an_alias_list_is_written_with_a_space_in_front_of_it() {
    assert_eq!(
        whole(r#"CREATE VIEW v ("Weird Name", "x y") AS SELECT 1, 2"#),
        r#"CREATE VIEW v ("Weird Name", "x y") AS SELECT 1, 2;"#
    );
}

/// Two spaces before `ALL`, and none before the body. Both measured.
#[test]
fn a_recursive_definition_is_written_as_its_two_sides() {
    assert_eq!(
        body(
            "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT * FROM t"
        ),
        "WITH RECURSIVE t (n) AS ((SELECT 1) UNION  ALL (SELECT (n + 1) FROM t WHERE (n < 3)))SELECT * FROM t"
    );
    assert_eq!(
        body("WITH RECURSIVE t(n) AS (SELECT 1 UNION SELECT n FROM t) SELECT * FROM t"),
        "WITH RECURSIVE t (n) AS ((SELECT 1) UNION (SELECT n FROM t))SELECT * FROM t"
    );
    assert_eq!(
        body(
            "WITH RECURSIVE t(k, v) USING KEY (k) AS (SELECT 1, 0 UNION SELECT k, v + 1 FROM recurring.t WHERE v < 2) SELECT * FROM t"
        ),
        "WITH RECURSIVE t (k, v) USING KEY (k)  AS ((SELECT 1, 0) UNION (SELECT k, (v + 1) FROM recurring.t WHERE (v < 2)))SELECT * FROM t"
    );
    assert_eq!(
        body(
            "WITH RECURSIVE t(k, v) USING KEY (k, v) AS (SELECT 1, 0 UNION SELECT r.k + 1, r.v FROM t, recurring.t AS r WHERE t.k < 2) SELECT * FROM t"
        ),
        "WITH RECURSIVE t (k, v) USING KEY (k, v)  AS ((SELECT 1, 0) UNION (SELECT (r.k + 1), r.v FROM t , recurring.t AS r WHERE (t.k < 2)))SELECT * FROM t"
    );
}

#[test]
fn comments_and_spacing_go_and_the_case_of_a_name_stays() {
    assert_eq!(
        whole("CREATE VIEW v AS SELECT  X /* a note */ FROM   T"),
        "CREATE VIEW v AS SELECT X FROM T;"
    );
}

#[test]
fn every_binary_operation_is_parenthesised_and_every_unary_one_parenthesises_its_operand() {
    assert_eq!(body("SELECT x + y * 2 - 1 FROM t"), "SELECT ((x + (y * 2)) - 1) FROM t");
    assert_eq!(
        body("SELECT x > 1 AND y < 2 OR b FROM t"),
        "SELECT (((x > 1) AND (y < 2)) OR b) FROM t"
    );
    assert_eq!(body("SELECT NOT b FROM t"), "SELECT (NOT b) FROM t");
    assert_eq!(body("SELECT ~x FROM t"), "SELECT ~(x) FROM t");
    assert_eq!(body("SELECT +x FROM t"), "SELECT +(x) FROM t");
    assert_eq!(body("SELECT -x FROM t"), "SELECT -(x) FROM t");
}

/// A minus in front of a number is part of the number, and it folds as many times as it is
/// written. A plus is not part of one and does not fold.
#[test]
fn a_minus_in_front_of_a_constant_folds_into_it() {
    assert_eq!(body("SELECT -1"), "SELECT -1");
    assert_eq!(body("SELECT - -3"), "SELECT 3");
    assert_eq!(body("SELECT +3"), "SELECT +(3)");
}

#[test]
fn the_null_tests_and_the_boolean_tests() {
    assert_eq!(body("SELECT x IS NULL FROM t"), "SELECT (x IS NULL) FROM t");
    assert_eq!(body("SELECT x ISNULL FROM t"), "SELECT (x IS NULL) FROM t");
    assert_eq!(body("SELECT x NOTNULL FROM t"), "SELECT (x IS NOT NULL) FROM t");
    assert_eq!(
        body("SELECT b IS TRUE FROM t"),
        "SELECT (CAST(b AS BOOLEAN) IS NOT DISTINCT FROM true) FROM t"
    );
    assert_eq!(
        body("SELECT b IS NOT TRUE FROM t"),
        "SELECT (CAST(b AS BOOLEAN) IS DISTINCT FROM true) FROM t"
    );
    assert_eq!(
        body("SELECT b IS FALSE FROM t"),
        "SELECT (CAST(b AS BOOLEAN) IS NOT DISTINCT FROM false) FROM t"
    );
    assert_eq!(body("SELECT b IS UNKNOWN FROM t"), "SELECT (b IS NULL) FROM t");
    assert_eq!(body("SELECT b IS NOT UNKNOWN FROM t"), "SELECT (b IS NOT NULL) FROM t");
    assert_eq!(
        body("SELECT x IS DISTINCT FROM y FROM t"),
        "SELECT (x IS DISTINCT FROM y) FROM t"
    );
}

#[test]
fn a_negated_between_or_in_is_a_not_around_the_plain_one() {
    assert_eq!(body("SELECT x BETWEEN 1 AND 10 FROM t"), "SELECT (x BETWEEN 1 AND 10) FROM t");
    assert_eq!(
        body("SELECT x NOT BETWEEN 1 AND 2 FROM t"),
        "SELECT (NOT (x BETWEEN 1 AND 2)) FROM t"
    );
    assert_eq!(body("SELECT x IN (1, 2, 3) FROM t"), "SELECT (x IN (1, 2, 3)) FROM t");
    assert_eq!(body("SELECT x NOT IN (1, 2) FROM t"), "SELECT (NOT (x IN (1, 2))) FROM t");
    assert_eq!(body("SELECT x IN (SELECT y FROM t)"), "SELECT (x = ANY(SELECT y FROM t))");
    assert_eq!(
        body("SELECT x NOT IN (SELECT y FROM t)"),
        "SELECT (NOT (x = ANY(SELECT y FROM t)))"
    );
    assert_eq!(body("SELECT x = ANY (SELECT y FROM t)"), "SELECT (x = ANY(SELECT y FROM t))");
    assert_eq!(
        body("SELECT x > ALL (SELECT y FROM t)"),
        "SELECT (NOT (x <= ANY(SELECT y FROM t)))"
    );
}

/// The four pattern operators have a word spelling and a symbol spelling, and the symbol is
/// what comes back either way.
#[test]
fn the_pattern_operators_come_back_as_symbols() {
    assert_eq!(body("SELECT s LIKE 'a' FROM t"), "SELECT (s ~~ 'a') FROM t");
    assert_eq!(body("SELECT s NOT LIKE 'a' FROM t"), "SELECT (s !~~ 'a') FROM t");
    assert_eq!(body("SELECT s ILIKE 'a' FROM t"), "SELECT (s ~~* 'a') FROM t");
    assert_eq!(body("SELECT s NOT ILIKE 'a' FROM t"), "SELECT (s !~~* 'a') FROM t");
    assert_eq!(body("SELECT s GLOB 'a' FROM t"), "SELECT (s ~~~ 'a') FROM t");
    assert_eq!(body("SELECT s !~ 'a' FROM t"), "SELECT (s !~ 'a') FROM t");
    assert_eq!(
        body("SELECT s NOT SIMILAR TO 'a' FROM t"),
        "SELECT (NOT regexp_full_match(s, 'a')) FROM t"
    );
}

#[test]
fn collate_has_no_parentheses_and_the_rest_of_the_operators_keep_their_spelling() {
    assert_eq!(body("SELECT s COLLATE NOCASE FROM t"), "SELECT s COLLATE NOCASE FROM t");
    assert_eq!(body("SELECT x // y FROM t"), "SELECT (x // y) FROM t");
    assert_eq!(body("SELECT x || y FROM t"), "SELECT (x || y) FROM t");
    assert_eq!(body("SELECT x @> y FROM t"), "SELECT (x @> y) FROM t");
    assert_eq!(body("SELECT x <=> y FROM t"), "SELECT (x <=> y) FROM t");
}

/// Always searched, always with an `ELSE`, and two spaces after the keyword.
#[test]
fn a_case_is_written_the_long_way_round() {
    assert_eq!(
        body("SELECT CASE WHEN x > 0 THEN 'a' WHEN x < 0 THEN 'b' ELSE 'c' END FROM t"),
        "SELECT CASE  WHEN ((x > 0)) THEN ('a') WHEN ((x < 0)) THEN ('b') ELSE 'c' END FROM t"
    );
    assert_eq!(
        body("SELECT CASE x WHEN 1 THEN 'a' END FROM t"),
        "SELECT CASE  WHEN ((x = 1)) THEN ('a') ELSE NULL END FROM t"
    );
}

#[test]
fn a_cast_writes_its_type_in_upper_case_with_a_space_after_the_comma() {
    assert_eq!(body("SELECT x::varchar FROM t"), "SELECT CAST(x AS VARCHAR) FROM t");
    assert_eq!(
        body("SELECT cast(x as decimal(4,1)) FROM t"),
        "SELECT CAST(x AS DECIMAL(4, 1)) FROM t"
    );
    assert_eq!(
        body("SELECT TRY_CAST(s AS INTEGER) FROM t"),
        "SELECT TRY_CAST(s AS INTEGER) FROM t"
    );
}

/// The names the grammar has a rule for, which come back under the one name the type has.
#[test]
fn a_standard_type_name_is_resolved_and_the_modifiers_it_was_written_with_survive() {
    let cast = |written: &str| body(&format!("SELECT CAST(x AS {written})"));
    assert_eq!(cast("int"), "SELECT CAST(x AS INTEGER)");
    assert_eq!(cast("numeric(5)"), "SELECT CAST(x AS DECIMAL(5))");
    assert_eq!(cast("decimal"), "SELECT CAST(x AS DECIMAL)");
    assert_eq!(cast("varchar(10)"), "SELECT CAST(x AS VARCHAR(10))");
    assert_eq!(cast("national character(2)"), "SELECT CAST(x AS VARCHAR(2))");
    // The argument of a float chose the type rather than sitting on it, so there is nothing
    // left of the ten by the time it is written back.
    assert_eq!(cast("float(10)"), "SELECT CAST(x AS FLOAT)");
    assert_eq!(cast("real"), "SELECT CAST(x AS FLOAT)");
    assert_eq!(cast("double precision"), "SELECT CAST(x AS DOUBLE)");
    assert_eq!(cast("time with time zone"), "SELECT CAST(x AS TIME WITH TIME ZONE)");
    assert_eq!(cast("int[]"), "SELECT CAST(x AS INTEGER[])");
    assert_eq!(cast("int[2][3]"), "SELECT CAST(x AS INTEGER[2][3])");
    assert_eq!(cast("map(int, varchar)"), "SELECT CAST(x AS MAP(INTEGER, VARCHAR))");
    assert_eq!(cast("union(a int)"), "SELECT CAST(x AS UNION(a INTEGER))");
}

/// `date` and `enum` have no rule in the grammar, so they keep the case they were written in.
#[test]
fn a_date_and_an_enum_keep_the_case_they_were_written_in() {
    let cast = |written: &str| body(&format!("SELECT CAST(x AS {written})"));
    assert_eq!(cast("date"), "SELECT CAST(x AS date)");
    assert_eq!(cast("Date[]"), "SELECT CAST(x AS Date[])");
    assert_eq!(cast("enum('a','b')"), "SELECT CAST(x AS enum('a', 'b'))");
    assert_eq!(cast("ENUM('x')"), "SELECT CAST(x AS ENUM('x'))");
}

/// A struct keeps the case of the field name and resolves the field type.
#[test]
fn a_struct_field_keeps_its_name_and_its_type_goes_round_again() {
    assert_eq!(body("SELECT CAST(x AS struct(a bool))"), "SELECT CAST(x AS STRUCT(a bool))");
    assert_eq!(
        body("SELECT CAST(x AS struct(\"A b\" int))"),
        "SELECT CAST(x AS STRUCT(\"A b\" INTEGER))"
    );
}

/// And every other name is the catalog's business, so the text is written back as it stands.
#[test]
fn a_type_name_the_grammar_has_no_rule_for_keeps_the_case_it_was_written_in() {
    let cast = |written: &str| body(&format!("SELECT CAST(x AS {written})"));
    assert_eq!(cast("text"), "SELECT CAST(x AS text)");
    assert_eq!(cast("TEXT"), "SELECT CAST(x AS TEXT)");
    assert_eq!(cast("DOUBLE"), "SELECT CAST(x AS DOUBLE)");
    assert_eq!(cast("bool"), "SELECT CAST(x AS bool)");
    assert_eq!(cast("\"bool\""), "SELECT CAST(x AS bool)");
    assert_eq!(cast("int4[]"), "SELECT CAST(x AS int4[])");
    assert_eq!(cast("TIMESTAMPTZ"), "SELECT CAST(x AS TIMESTAMPTZ)");
    // The one name that comes back quoted, for the reason written on `catalogued`.
    assert_eq!(cast("JSON"), "SELECT CAST(x AS \"JSON\")");
    assert_eq!(cast("json"), "SELECT CAST(x AS \"json\")");
    assert_eq!(cast("json[]"), "SELECT CAST(x AS \"json\"[])");
    assert_eq!(cast("struct(a json)"), "SELECT CAST(x AS STRUCT(a \"json\"))");
}

#[test]
fn a_star_count_is_a_function_of_its_own_and_a_list_is_a_call() {
    assert_eq!(body("SELECT count(*) FROM t"), "SELECT count_star() FROM t");
    assert_eq!(body("SELECT count() FROM t"), "SELECT count_star() FROM t");
    assert_eq!(body("SELECT count(DISTINCT x) FROM t"), "SELECT count(DISTINCT x) FROM t");
    assert_eq!(body("SELECT [1, 2, 3]"), "SELECT list_value(1, 2, 3)");
    assert_eq!(body("SELECT []"), "SELECT list_value()");
}

/// A function name goes through the same quoting rule an identifier does, so the ones that are
/// keywords in a class come back quoted.
#[test]
fn a_function_name_is_quoted_when_it_is_a_keyword() {
    assert_eq!(body("SELECT nullif(x, 1) FROM t"), "SELECT \"nullif\"(x, 1) FROM t");
    assert_eq!(body("SELECT length(s) FROM t"), "SELECT length(s) FROM t");
}

#[test]
fn the_literals() {
    assert_eq!(body("SELECT NULL, TRUE, FALSE"), "SELECT NULL, true, false");
    assert_eq!(body("SELECT 1.50, .5, 1_000"), "SELECT 1.50, .5, 1000");
    assert_eq!(body("SELECT 'it''s'"), "SELECT 'it''s'");
}

/// A number comes back as the value it was read as, which is three rules and not one.
#[test]
fn a_number_is_written_back_as_the_value_the_shape_of_it_made() {
    assert_eq!(body("SELECT 007, 1_000"), "SELECT 7, 1000");
    assert_eq!(body("SELECT 1.50, 00.5, 1., 0.0"), "SELECT 1.50, 0.5, 1, 0.0");
    assert_eq!(body("SELECT 1e3, 1.5e2, 1e-3, 5e-4"), "SELECT 1000.0, 150.0, 0.001, 0.0005");
    assert_eq!(body("SELECT 5e-5, 2.5e-5, 1e-10"), "SELECT 5e-05, 2.5e-05, 1e-10");
    assert_eq!(body("SELECT 1e15, 1e16, 1e100"), "SELECT 1000000000000000.0, 1e+16, 1e+100");
}

/// The part of an `EXTRACT` is a keyword and a keyword has one spelling.
#[test]
fn an_extract_is_a_date_part_call_and_the_keyword_it_named_has_one_spelling() {
    assert_eq!(body("SELECT extract(year FROM d)"), "SELECT date_part('YEAR', d)");
    assert_eq!(body("SELECT extract(years FROM d)"), "SELECT date_part('YEAR', d)");
    assert_eq!(body("SELECT extract(seconds FROM d)"), "SELECT date_part('SECOND', d)");
    // Two of the thirteen are written back plural, which is a list and not a rule.
    assert_eq!(
        body("SELECT extract(millisecond FROM d)"),
        "SELECT date_part('MILLISECONDS', d)"
    );
    assert_eq!(
        body("SELECT extract(microseconds FROM d)"),
        "SELECT date_part('MICROSECONDS', d)"
    );
    assert_eq!(body("SELECT extract(millennia FROM d)"), "SELECT date_part('MILLENNIUM', d)");
    // A word the grammar does not name as a keyword is an identifier and keeps its case.
    assert_eq!(body("SELECT extract(epoch FROM d)"), "SELECT date_part('epoch', d)");
    assert_eq!(body("SELECT extract(dow FROM d)"), "SELECT date_part('dow', d)");
}

/// The two spellings of the one operator, which is not a function name however much it looks it.
#[test]
fn coalesce_and_ifnull_are_one_operator_and_it_is_written_in_upper_case() {
    assert_eq!(body("SELECT coalesce(x, y)"), "SELECT COALESCE(x, y)");
    assert_eq!(body("SELECT IfNull(x, y)"), "SELECT COALESCE(x, y)");
    // Including the one argument form, which is not folded away.
    assert_eq!(body("SELECT coalesce(x)"), "SELECT COALESCE(x)");
    // And no other name does this, which `nullif` is the one to check against.
    assert_eq!(body("SELECT nullif(x, y)"), "SELECT \"nullif\"(x, y)");
    assert_eq!(body("SELECT greatest(x, y)"), "SELECT greatest(x, y)");
}

#[test]
fn the_modifiers_hang_off_the_query_and_not_off_the_select() {
    assert_eq!(body("SELECT x FROM t LIMIT 5 OFFSET 2"), "SELECT x FROM t LIMIT 5 OFFSET 2");
    assert_eq!(body("SELECT x FROM t LIMIT 10 PERCENT"), "SELECT x FROM t LIMIT (10) %");
    assert_eq!(
        body("SELECT x FROM t ORDER BY x ASC, y NULLS LAST"),
        "SELECT x FROM t ORDER BY x ASC, y NULLS LAST"
    );
    assert_eq!(body("SELECT x FROM t ORDER BY ALL"), "SELECT x FROM t ORDER BY COLUMNS(*)");
    assert_eq!(body("SELECT x FROM t GROUP BY ALL"), "SELECT x FROM t GROUP BY ALL");
    assert_eq!(
        body("SELECT x FROM t GROUP BY x HAVING x > 0"),
        "SELECT x FROM t GROUP BY x HAVING (x > 0)"
    );
    assert_eq!(
        body("SELECT DISTINCT ON (x) x, y FROM t"),
        "SELECT DISTINCT ON (x) x, y FROM t"
    );
}

/// A branch that is a set operation of its own is written bare, and a bare left branch loses the
/// space that would follow it. Upstream's, and reproduced because the column is a comparison.
#[test]
fn a_chain_of_set_operations_loses_a_space_in_the_middle() {
    assert_eq!(
        body("SELECT x FROM t UNION ALL SELECT y FROM t"),
        "(SELECT x FROM t) UNION ALL (SELECT y FROM t)"
    );
    assert_eq!(
        body("SELECT x FROM t UNION SELECT y FROM t UNION SELECT 1"),
        "(SELECT x FROM t) UNION (SELECT y FROM t)UNION (SELECT 1)"
    );
    assert_eq!(
        body("SELECT x FROM t UNION DISTINCT SELECT y FROM t"),
        "(SELECT x FROM t) UNION (SELECT y FROM t)"
    );
}

#[test]
fn a_values_body_is_wrapped_in_a_select_that_names_it() {
    assert_eq!(
        body("VALUES (1, 'a'), (2, 'b')"),
        "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS valueslist"
    );
}

/// A space before each comma, which is upstream's and is not a typo here.
#[test]
fn a_from_list_has_a_space_before_the_comma() {
    assert_eq!(body("SELECT 1 FROM t AS t1, t AS t2"), "SELECT 1 FROM t AS t1 , t AS t2");
}

#[test]
fn a_from_item_and_its_aliases() {
    assert_eq!(body("SELECT 1 FROM t AS r(n)"), "SELECT 1 FROM t AS r(n)");
    assert_eq!(body("SELECT 1 FROM main.t"), "SELECT 1 FROM main.t");
    assert_eq!(
        body("SELECT 1 FROM (SELECT x FROM t) AS sub"),
        "SELECT 1 FROM (SELECT x FROM t) AS sub"
    );
    assert_eq!(body("SELECT 1 FROM range(10)"), "SELECT 1 FROM \"range\"(10)");
}

/// Joins are parenthesised, `FULL OUTER` loses a word, `NATURAL` gains one, and an `ON` gets a
/// second pair of parentheses on top of the ones the condition already has.
#[test]
fn a_join_is_parenthesised_and_so_is_its_condition_twice() {
    assert_eq!(
        body("SELECT 1 FROM t AS a JOIN t AS b ON a.x = b.y"),
        "SELECT 1 FROM (t AS a INNER JOIN t AS b ON ((a.x = b.y)))"
    );
    assert_eq!(
        body("SELECT 1 FROM t LEFT JOIN t AS u USING (x)"),
        "SELECT 1 FROM (t LEFT JOIN t AS u USING (x))"
    );
    assert_eq!(
        body("SELECT 1 FROM t CROSS JOIN t AS u"),
        "SELECT 1 FROM (t CROSS JOIN t AS u)"
    );
    assert_eq!(
        body("SELECT 1 FROM t FULL OUTER JOIN t AS u ON t.x = u.x"),
        "SELECT 1 FROM (t FULL JOIN t AS u ON ((t.x = u.x)))"
    );
    assert_eq!(
        body("SELECT 1 FROM t NATURAL JOIN t AS u"),
        "SELECT 1 FROM (t NATURAL INNER JOIN t AS u)"
    );
    assert_eq!(
        body("SELECT 1 FROM t POSITIONAL JOIN t AS u"),
        "SELECT 1 FROM (t POSITIONAL JOIN t AS u)"
    );
}

#[test]
fn a_target_keeps_its_alias_and_a_star_keeps_its_replace_list() {
    assert_eq!(body("SELECT 1 + 2 AS \"quoted alias\""), "SELECT (1 + 2) AS \"quoted alias\"");
    assert_eq!(body("SELECT x AS \"select\" FROM t"), "SELECT x AS \"select\" FROM t");
    assert_eq!(body("SELECT t.* FROM t"), "SELECT t.* FROM t");
    assert_eq!(
        body("SELECT * REPLACE (x + 1 AS x) FROM t"),
        "SELECT * REPLACE ((x + 1) AS x) FROM t"
    );
}

#[test]
fn a_describe_gets_parentheses_round_what_it_describes() {
    assert_eq!(body("DESCRIBE SELECT 1"), "DESCRIBE (SELECT 1)");
}

/// Every string on the right was read out of `duckdb_views()` on the pin for the query on the
/// left, which is also the column name the same window gets when the target has no alias.
#[test]
fn a_window_is_written_with_the_parts_that_were_written_in_it() {
    assert_eq!(
        body("SELECT row_number() OVER () AS n FROM t"),
        "SELECT row_number() OVER () AS n FROM t"
    );
    assert_eq!(
        body(
            "SELECT row_number() OVER (PARTITION BY a ORDER BY b DESC NULLS FIRST) AS n FROM t"
        ),
        "SELECT row_number() OVER (PARTITION BY a ORDER BY b DESC NULLS FIRST) AS n FROM t"
    );
    assert_eq!(
        body(
            "SELECT sum(i) OVER (PARTITION BY i, i+1 ORDER BY i ASC NULLS LAST, i DESC) AS n FROM t"
        ),
        "SELECT sum(i) OVER (PARTITION BY i, (i + 1) ORDER BY i ASC NULLS LAST, i DESC) AS n FROM t"
    );
    assert_eq!(
        body("SELECT sum(DISTINCT i) OVER (ORDER BY i) AS n FROM t"),
        "SELECT sum(DISTINCT i) OVER (ORDER BY i) AS n FROM t"
    );
    assert_eq!(
        body("SELECT first_value(i IGNORE NULLS) OVER (ORDER BY i) AS n FROM t"),
        "SELECT first_value(i IGNORE NULLS) OVER (ORDER BY i) AS n FROM t"
    );
    assert_eq!(
        body("SELECT first_value(i RESPECT NULLS) OVER (ORDER BY i) AS n FROM t"),
        "SELECT first_value(i) OVER (ORDER BY i) AS n FROM t"
    );
    assert_eq!(
        body("SELECT count(*) OVER () AS n FROM t"),
        "SELECT count() OVER () AS n FROM t"
    );
    assert_eq!(
        body("SELECT main.sum(i) OVER (ORDER BY i) AS n FROM t"),
        "SELECT main.sum(i) OVER (ORDER BY i) AS n FROM t"
    );
}

/// Every string on the right was read out of `duckdb_views()` on the pin. The word `WHERE` is
/// written back whether or not it was written, because the pin writes it back either way.
#[test]
fn a_filter_is_written_after_the_call_and_before_the_over() {
    assert_eq!(
        body("SELECT sum(x) FILTER (WHERE y > 1) FROM t"),
        "SELECT sum(x) FILTER (WHERE (y > 1)) FROM t"
    );
    assert_eq!(
        body("SELECT sum(x) FILTER (y > 1) FROM t"),
        "SELECT sum(x) FILTER (WHERE (y > 1)) FROM t"
    );
    assert_eq!(
        body("SELECT count(*) FILTER (WHERE b) FROM t"),
        "SELECT count_star() FILTER (WHERE b) FROM t"
    );
    assert_eq!(
        body("SELECT count() FILTER (WHERE b) FROM t"),
        "SELECT count_star() FILTER (WHERE b) FROM t"
    );
    assert_eq!(
        body("SELECT sum(x) FILTER (WHERE y > 1) OVER (ORDER BY x) FROM t"),
        "SELECT sum(x) FILTER (WHERE (y > 1)) OVER (ORDER BY x) FROM t"
    );
    assert_eq!(
        body("SELECT sum(DISTINCT x) FILTER (WHERE b) OVER () FROM t"),
        "SELECT sum(DISTINCT x) FILTER (WHERE b) OVER () FROM t"
    );
    assert_eq!(
        body("SELECT count(*) FILTER (WHERE b) OVER () FROM t"),
        "SELECT count() FILTER (WHERE b) OVER () FROM t"
    );
}

/// The default frame is not written, and neither is the `RANGE` that was written in its place.
#[test]
fn a_frame_is_written_only_when_it_is_not_the_one_that_was_assumed() {
    assert_eq!(
        body(
            "SELECT sum(i) OVER (ORDER BY i RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n FROM t"
        ),
        "SELECT sum(i) OVER (ORDER BY i) AS n FROM t"
    );
    assert_eq!(
        body("SELECT sum(i) OVER (ORDER BY i RANGE UNBOUNDED PRECEDING) AS n FROM t"),
        "SELECT sum(i) OVER (ORDER BY i) AS n FROM t"
    );
    assert_eq!(
        body(
            "SELECT sum(i) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE NO OTHERS) AS n FROM t"
        ),
        "SELECT sum(i) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n FROM t"
    );
    assert_eq!(
        body("SELECT sum(i) OVER (ORDER BY i ROWS CURRENT ROW) AS n FROM t"),
        "SELECT sum(i) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS n FROM t"
    );
    assert_eq!(
        body(
            "SELECT sum(i) OVER (ORDER BY i ROWS BETWEEN (1+1) PRECEDING AND CURRENT ROW) AS n FROM t"
        ),
        "SELECT sum(i) OVER (ORDER BY i ROWS BETWEEN (1 + 1) PRECEDING AND CURRENT ROW) AS n FROM t"
    );
    assert_eq!(
        body(
            "SELECT sum(i) OVER (ORDER BY i GROUPS BETWEEN CURRENT ROW AND 2 FOLLOWING EXCLUDE CURRENT ROW) AS n FROM t"
        ),
        "SELECT sum(i) OVER (ORDER BY i GROUPS BETWEEN CURRENT ROW AND 2 FOLLOWING EXCLUDE CURRENT ROW) AS n FROM t"
    );
    assert_eq!(
        body(
            "SELECT sum(i) OVER (ORDER BY i RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS n FROM t"
        ),
        "SELECT sum(i) OVER (ORDER BY i RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS n FROM t"
    );
    assert_eq!(
        body(
            "SELECT sum(i) OVER (ORDER BY i RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS n FROM t"
        ),
        "SELECT sum(i) OVER (ORDER BY i RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS n FROM t"
    );
}

/// A frame over the whole partition measures the same however it says it does, and the three
/// spellings come back as the one upstream picks.
#[test]
fn a_frame_that_covers_the_partition_is_written_as_a_row_count() {
    for unit in ["ROWS", "RANGE", "GROUPS"] {
        assert_eq!(
            body(&format!(
                "SELECT sum(i) OVER (ORDER BY i {unit} BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS n FROM t"
            )),
            "SELECT sum(i) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS n FROM t"
        );
    }
    assert_eq!(
        body(
            "SELECT sum(i) OVER (ORDER BY i RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS n FROM t"
        ),
        "SELECT sum(i) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS n FROM t"
    );
}

/// A named window is gone by the time anything is written back out, which is upstream's answer
/// as well: the `WINDOW` clause does not survive a round trip through the catalog there.
#[test]
fn a_named_window_is_written_out_where_it_was_used() {
    assert_eq!(
        body("SELECT sum(i) OVER w AS n FROM t WINDOW w AS (PARTITION BY i ORDER BY i)"),
        "SELECT sum(i) OVER (PARTITION BY i ORDER BY i) AS n FROM t"
    );
    assert_eq!(
        body("SELECT sum(i) OVER (w) AS n FROM t WINDOW w AS (ORDER BY i)"),
        "SELECT sum(i) OVER (ORDER BY i) AS n FROM t"
    );
    assert_eq!(
        body(
            "SELECT sum(i) OVER (w ROWS UNBOUNDED PRECEDING) AS n FROM t WINDOW w AS (PARTITION BY i)"
        ),
        "SELECT sum(i) OVER (PARTITION BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS n FROM t"
    );
    assert_eq!(
        body("SELECT sum(i) OVER (w PARTITION BY i) AS n FROM t WINDOW w AS (ORDER BY i)"),
        "SELECT sum(i) OVER (PARTITION BY i ORDER BY i) AS n FROM t"
    );
    assert_eq!(
        body("SELECT sum(i) OVER v AS n FROM t WINDOW w AS (ORDER BY i), v AS (w)"),
        "SELECT sum(i) OVER (ORDER BY i) AS n FROM t"
    );
}
