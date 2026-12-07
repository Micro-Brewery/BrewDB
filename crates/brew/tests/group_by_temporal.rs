//! Regression tests for GROUP BY matching of temporal and call-scoped functions under non-UTC time zones.

use brew::Database;
use brew_common::Value;

#[test]
fn group_by_date_trunc_and_extract_succeed_in_non_utc_timezone() {
    let db = Database::new();
    let conn = db.connect();
    conn.execute("SET TimeZone = 'Asia/Shanghai'").expect("set timezone");
    conn.execute("CREATE TABLE hits (uid BIGINT, ts TIMESTAMP, tstz TIMESTAMPTZ, phrase VARCHAR)")
        .expect("create table");
    conn.execute(
        "INSERT INTO hits VALUES
         (1, TIMESTAMP '2013-07-14 01:02:03', TIMESTAMPTZ '2013-07-14 01:02:03+00', 'a'),
         (1, TIMESTAMP '2013-07-14 01:02:45', TIMESTAMPTZ '2013-07-14 01:02:45+00', 'a'),
         (2, TIMESTAMP '2013-07-14 01:05:10', TIMESTAMPTZ '2013-07-14 01:05:10+00', 'b')",
    )
    .expect("insert rows");

    // ClickBench Q18 pattern: extract(minute FROM EventTime) AS m ... GROUP BY ..., m, ...
    let q18 = conn
        .execute(
            "SELECT uid, extract(minute FROM ts) AS m, phrase, COUNT(*)
             FROM hits
             GROUP BY uid, m, phrase
             ORDER BY COUNT(*) DESC, uid",
        )
        .expect("Q18 pattern must bind and execute in non-UTC timezone");
    let rows18: Vec<Vec<Value>> = q18.rows().collect();
    assert_eq!(rows18.len(), 2);
    assert_eq!(rows18[0][1], Value::BigInt(2));
    assert_eq!(rows18[0][3], Value::BigInt(2));
    assert_eq!(rows18[1][1], Value::BigInt(5));
    assert_eq!(rows18[1][3], Value::BigInt(1));

    // ClickBench Q42 pattern: DATE_TRUNC('minute', EventTime) ... GROUP BY DATE_TRUNC('minute', EventTime)
    let q42 = conn
        .execute(
            "SELECT DATE_TRUNC('minute', ts) AS M, COUNT(*) AS PageViews
             FROM hits
             GROUP BY DATE_TRUNC('minute', ts)
             ORDER BY DATE_TRUNC('minute', ts)",
        )
        .expect("Q42 pattern must bind and execute in non-UTC timezone");
    let rows42: Vec<Vec<Value>> = q42.rows().collect();
    assert_eq!(rows42.len(), 2);
    assert_eq!(rows42[0][1], Value::BigInt(2));
    assert_eq!(rows42[1][1], Value::BigInt(1));

    // TIMESTAMPTZ pattern (explicitly exercises call-scoped bind_scoped_scalar under non-UTC timezone).
    let zoned = conn
        .execute(
            "SELECT DATE_TRUNC('minute', tstz) AS M, COUNT(*)
             FROM hits
             GROUP BY DATE_TRUNC('minute', tstz)
             ORDER BY DATE_TRUNC('minute', tstz)",
        )
        .expect("zoned DATE_TRUNC GROUP BY must bind and execute in non-UTC timezone");
    let rows_zoned: Vec<Vec<Value>> = zoned.rows().collect();
    assert_eq!(rows_zoned.len(), 2);
    assert_eq!(rows_zoned[0][1], Value::BigInt(2));
    assert_eq!(rows_zoned[1][1], Value::BigInt(1));
}
