//! Rows that go to the caller while the query runs.
//!
//! A query result is normally all in memory before the caller sees the first row. That is the
//! right shape for a program that embeds the database and reads the result as a value, and the
//! wrong one for a server that sends the rows on a socket: the first row waits for the last one,
//! and a result of a hundred million rows is a hundred million rows of memory. A caller that wants
//! the rows as they come gives a [`RowSink`] to [`streaming`], and the next large query of the
//! statement it names sends its rows there instead of into the result.

use std::cell::RefCell;

pub use brew_pipeline::RowSink;

/// The sink and the text of the statement whose rows it takes.
struct Waiting {
    sql: String,
    sink: Box<dyn RowSink>,
    query_id: Option<u64>,
}

thread_local! {
    /// The sink that [`streaming`] set on this thread, until a query takes it or `streaming` ends.
    static SINK: RefCell<Option<Waiting>> = const { RefCell::new(None) };
}

/// Runs `run` with `sink` ready to take the rows of the query of the statement `sql`.
///
/// The public execution of `sql` on this thread binds the registration to its identity. Internal
/// parameter, constraint and EXPLAIN evaluation keeps that identity with output suppressed. Only a query that reads a table and
/// is expected to give many rows takes it, because a thread to run the query costs more than a
/// small result. A result whose rows went to the sink has no rows and says so with
/// [`QueryResult::streamed`](crate::QueryResult::streamed).
pub fn streaming<R>(sql: &str, sink: Box<dyn RowSink>, run: impl FnOnce() -> R) -> R {
    struct Restore(Option<Waiting>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let unused = SINK.with(|slot| slot.replace(self.0.take()));
            drop(unused);
        }
    }
    let previous =
        SINK.with(|slot| slot.replace(Some(Waiting { sql: sql.to_owned(), sink, query_id: None })));
    let _restore = Restore(previous);
    run()
}

/// The sink bound at the public entry to this execution identity.
pub(crate) fn take(query_id: u64) -> Option<Box<dyn RowSink>> {
    SINK.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.as_ref().is_some_and(|waiting| waiting.query_id == Some(query_id)) {
            return slot.take().map(|waiting| waiting.sink);
        }
        None
    })
}

/// Whether a sink waits for this execution identity, without taking it.
pub(crate) fn waits(query_id: u64) -> bool {
    SINK.with(|slot| {
        slot.borrow().as_ref().is_some_and(|waiting| waiting.query_id == Some(query_id))
    })
}

/// Claim the waiting registration for exactly one public execution.
pub(crate) fn bind(sql: &str, query_id: u64) -> bool {
    SINK.with(|slot| {
        let mut slot = slot.borrow_mut();
        let Some(waiting) =
            slot.as_mut().filter(|waiting| waiting.sql == sql && waiting.query_id.is_none())
        else {
            return false;
        };
        waiting.query_id = Some(query_id);
        true
    })
}

/// Release an unused binding, including an execution that failed or unwound.
pub(crate) fn unbind(query_id: u64) {
    SINK.with(|slot| {
        if let Some(waiting) =
            slot.borrow_mut().as_mut().filter(|waiting| waiting.query_id == Some(query_id))
        {
            waiting.query_id = None;
        }
    });
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;
    use brew_common::{LogicalType, Origin, Result};
    use brew_vector::Chunk;

    struct Discard;
    impl RowSink for Discard {
        fn start(&mut self, _: &[String], _: &[LogicalType], _: &[Option<Origin>]) -> Result<()> {
            Ok(())
        }
        fn rows(&mut self, _: Chunk) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn identical_sql_nested_registration_and_unwind_restore_outer_output() {
        streaming("same", Box::new(Discard), || {
            assert!(bind("same", 10));
            assert!(!bind("same", 11), "an inner execution cannot claim an outer binding");
            let failed = catch_unwind(AssertUnwindSafe(|| {
                streaming("same", Box::new(Discard), || {
                    assert!(bind("same", 11));
                    assert!(take(10).is_none());
                    assert!(waits(11));
                    panic!("the inner operation failed");
                })
            }));
            assert!(failed.is_err());
            assert!(waits(10), "the outer registration was restored");
            assert!(take(11).is_none());
            assert!(take(10).is_some());
            assert!(take(10).is_none(), "single consumption");
        });
        assert!(!waits(10));
    }

    #[test]
    fn failed_execution_releases_only_its_own_unused_binding() {
        streaming("query", Box::new(Discard), || {
            assert!(bind("query", 20));
            unbind(21);
            assert!(waits(20));
            unbind(20);
            assert!(bind("query", 21));
            assert!(take(21).is_some());
        });
    }
}

#[cfg(test)]
mod execution_tests {
    use std::cell::Cell;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::rc::Rc;
    use std::sync::Arc;

    use brew_common::session::Postgres;

    use super::*;
    use crate::{Connection, Database};
    use brew_common::{LogicalType, Origin, Result};
    use brew_vector::Chunk;

    struct Count(Rc<Cell<usize>>);
    impl RowSink for Count {
        fn start(&mut self, _: &[String], _: &[LogicalType], _: &[Option<Origin>]) -> Result<()> {
            Ok(())
        }
        fn rows(&mut self, chunk: Chunk) -> Result<()> {
            self.0.set(self.0.get() + chunk.len());
            Ok(())
        }
    }

    fn connection() -> (Database, Connection) {
        let db = Database::new();
        db.execute("CREATE TABLE stream_scope AS SELECT i FROM range(60000) r(i)").expect("table");
        let on = postgres(&db);
        (db, on)
    }

    fn postgres(db: &Database) -> Connection {
        let on = db.connect();
        on.set_postgres(Arc::new(Postgres {
            advisory: Arc::default(),
            settings: brew_common::guc::Settings::new(true),
            version: "scope test".into(),
            input: None,
            backend: -93403,
            database: 1,
        }));
        on
    }

    fn projection_database() -> Database {
        Database::with_config(crate::Config::new().with_threads(4).unwrap().with_yielding(false))
    }

    fn projection_connection() -> (Database, Connection) {
        let db = projection_database();
        let on = postgres(&db);
        on.execute("CREATE TABLE big AS SELECT i, 'row ' || i AS t FROM range(0, 200000) r(i)")
            .unwrap();
        (db, on)
    }

    struct Prefix {
        next: Rc<Cell<i64>>,
        check_length: bool,
    }
    impl RowSink for Prefix {
        fn start(&mut self, _: &[String], _: &[LogicalType], _: &[Option<Origin>]) -> Result<()> {
            Ok(())
        }
        fn rows(&mut self, chunk: Chunk) -> Result<()> {
            for row in 0..chunk.len() {
                let i = self.next.get();
                assert_eq!(chunk.value_at(row, 0), brew_common::Value::BigInt(i));
                if self.check_length {
                    assert_eq!(chunk.value_at(row, 1), brew_common::Value::Integer(5));
                }
                self.next.set(i + 1);
            }
            Ok(())
        }
    }

    #[test]
    fn postgres_streams_prepared_projections_in_parallel() {
        let (_db, on) = projection_connection();
        let heavy = "SELECT i, length(regexp_replace(t, '[0-9]+', 'x')) FROM big";
        let instances = |sql: &str| {
            let count = Rc::new(Cell::new(0));
            let sink = Prefix { next: count.clone(), check_length: sql == heavy };
            let result = streaming(sql, Box::new(sink), || on.query(sql)).unwrap();
            assert!(result.streamed());
            assert_eq!(count.get(), 200000);
            let pipelines = &result.metrics().unwrap().pipelines;
            assert_eq!(pipelines.len(), 1);
            pipelines[0].instances
        };
        assert!(instances(heavy) > 1);
        assert!(instances("SELECT i, length(upper(t)) FROM big") > 1);
        assert!(instances("SELECT i, abs(i) FROM big") > 1);
        assert!(instances("SELECT i, cast(i as integer) FROM big") > 1);
        assert_eq!(instances("SELECT i, cast(i as double precision)::integer FROM big"), 1);
        assert_eq!(instances("SELECT i, abs(i), random() FROM big"), 1);
        assert_eq!(instances("SELECT i, length(regexp_replace(t, '[0-9]+', t)) FROM big"), 1);
        assert_eq!(
            instances("SELECT i, length(regexp_replace(t, '[0-9]+', 'x')), random() FROM big"),
            1
        );
        assert_eq!(instances("SELECT i, 10 / (i - 200010) FROM big"), 1);
        let sql = "SELECT i, 10 / (i - 199990) FROM big";
        let count = Rc::new(Cell::new(0));
        let sink = Prefix { next: count.clone(), check_length: false };
        let error = streaming(sql, Box::new(sink), || on.query(sql)).unwrap_err();
        assert_eq!(error.sqlstate(), Some(brew_common::SqlState::DIVISION_BY_ZERO));
        assert_eq!(count.get(), 199990);
    }

    #[test]
    fn postgres_parallel_projection_checks_nullable_text_and_integer_boundaries() {
        use brew_common::Value::{BigInt, Integer, Null, SmallInt, Varchar};

        struct Check(Rc<Cell<i64>>);
        impl RowSink for Check {
            fn start(
                &mut self,
                _: &[String],
                _: &[LogicalType],
                _: &[Option<Origin>],
            ) -> Result<()> {
                Ok(())
            }

            fn rows(&mut self, chunk: Chunk) -> Result<()> {
                for row in 0..chunk.len() {
                    let i = self.0.get();
                    assert_eq!(chunk.value_at(row, 0), BigInt(i));
                    if i % 3 == 0 {
                        for column in 1..=7 {
                            assert_eq!(chunk.value_at(row, column), Null);
                        }
                    } else {
                        let x = if i % 3 == 1 { i32::MIN } else { i32::MAX };
                        let y = if i % 3 == 1 { i16::MIN } else { i16::MAX };
                        assert_eq!(chunk.value_at(row, 1), Varchar("中文AB".into()));
                        assert_eq!(chunk.value_at(row, 2), Integer(4));
                        assert_eq!(chunk.value_at(row, 3), BigInt(i64::from(x).abs()));
                        assert_eq!(chunk.value_at(row, 4), Integer(x));
                        assert_eq!(chunk.value_at(row, 5), SmallInt(y));
                        assert_eq!(chunk.value_at(row, 6), Integer(i32::from(y).abs()));
                        assert_eq!(chunk.value_at(row, 7), SmallInt(32767));
                    }
                    self.0.set(i + 1);
                }
                Ok(())
            }
        }

        let db = projection_database();
        db.execute(
            "CREATE TABLE limits AS SELECT i,
                CASE WHEN i % 3 <> 0 THEN '中文ab' END AS t,
                CAST(CASE i % 3 WHEN 1 THEN -2147483648 WHEN 2 THEN 2147483647 END AS BIGINT) AS x,
                CAST(CASE i % 3 WHEN 1 THEN -32768 WHEN 2 THEN 32767 END AS INTEGER) AS y,
                CAST(CASE WHEN i % 3 <> 0 THEN -32767 END AS BIGINT) AS z
             FROM range(200000) r(i)",
        )
        .unwrap();
        let on = postgres(&db);
        let sql = "SELECT i, upper(t), length(upper(t)), abs(x), x::integer,
                          y::smallint, abs(y), abs(z::smallint) FROM limits";
        let count = Rc::new(Cell::new(0));
        let result = streaming(sql, Box::new(Check(count.clone())), || on.query(sql)).unwrap();
        assert!(result.streamed());
        assert_eq!(count.get(), 200000);
        assert!(result.metrics().unwrap().pipelines[0].instances > 1);
    }

    #[test]
    fn postgres_parallel_projection_returns_the_first_integer_overflow() {
        let db = projection_database();
        db.execute(
            "CREATE TABLE failures AS SELECT i,
                CASE WHEN i = 32785 THEN CAST('-9223372036854775808' AS BIGINT) ELSE -i END AS x,
                CASE WHEN i = 32786 THEN 2147483648 ELSE i END AS y,
                CASE WHEN i = 170000 THEN -2147483649 ELSE i END AS z
             FROM range(200000) r(i)",
        )
        .unwrap();
        let on = postgres(&db);
        // The first expression fails in a later morsel. Within the failing
        // batch the second expression fails one row *after* the third.
        for (projection, rows, message) in [
            ("z::integer, y::integer, abs(x)", 32785, "bigint out of range"),
            ("z::integer, y::integer", 32786, "integer out of range"),
            ("z::integer", 170000, "integer out of range"),
        ] {
            let sql = format!("SELECT i, {projection} FROM failures");
            let count = Rc::new(Cell::new(0));
            let sink = Prefix { next: count.clone(), check_length: false };
            let error = streaming(&sql, Box::new(sink), || on.query(&sql)).unwrap_err();
            assert_eq!(error.sqlstate(), Some(brew_common::SqlState::NUMERIC_VALUE_OUT_OF_RANGE));
            assert_eq!(error.message(), message);
            assert_eq!(count.get(), rows);
            assert_eq!(db.memory().used(), 0);
        }
    }

    #[test]
    fn postgres_parallel_projection_releases_queued_rows_on_interrupt() {
        struct Interrupt(Connection, Rc<Cell<usize>>);
        impl RowSink for Interrupt {
            fn start(
                &mut self,
                _: &[String],
                _: &[LogicalType],
                _: &[Option<Origin>],
            ) -> Result<()> {
                Ok(())
            }
            fn rows(&mut self, chunk: Chunk) -> Result<()> {
                assert!(!chunk.is_empty());
                assert_eq!(self.1.replace(chunk.len()), 0);
                self.0.interrupt();
                Ok(())
            }
        }

        let (db, on) = projection_connection();
        let sql = "SELECT i, length(upper(t)), abs(i), i::integer FROM big";
        let seen = Rc::new(Cell::new(0));
        let sink = Interrupt(on.clone(), seen.clone());
        let error = streaming(sql, Box::new(sink), || on.query(sql)).unwrap_err();
        assert_eq!(error.code(), brew_common::ErrorCode::Interrupt);
        assert!(seen.get() > 0);
        assert_eq!(db.memory().used(), 0);
        assert_eq!(on.query("SELECT 42").unwrap().len(), 1);
    }

    #[test]
    fn postgres_parallel_projection_keeps_the_first_rows_and_first_error() {
        use brew_common::{Error, LogicalType::BigInt, Value};
        use brew_expr::function::{FunctionDescriptor, ScalarFunction, ScalarFunctionArgs};
        use brew_vector::Vector;
        use std::sync::{Condvar, Mutex};

        // Make the first chunk wait for another instance to evaluate a later
        // chunk. Prefix recovery may evaluate both chunks more than once.
        #[derive(Debug, Default)]
        struct Fail(Mutex<bool>, Condvar);
        impl ScalarFunction for Fail {
            fn supports_read_ahead(&self, _: &[&LogicalType], _: &LogicalType) -> bool {
                true
            }
            fn evaluate(&self, call: ScalarFunctionArgs<'_>) -> Result<Vector> {
                let input = call.arguments[0];
                for row in 0..call.rows {
                    match input.try_value_at(row)? {
                        Value::BigInt(17) => {
                            let ready = self
                                .1
                                .wait_timeout_while(
                                    self.0.lock().unwrap(),
                                    std::time::Duration::from_secs(10),
                                    |ready| !*ready,
                                )
                                .unwrap();
                            assert!(*ready.0, "no second worker");
                            return Err(Error::invalid_input("first error"));
                        }
                        Value::BigInt(i) if i > 17 => {
                            *self.0.lock().unwrap() = true;
                            self.1.notify_all();
                            return Err(Error::invalid_input("later error"));
                        }
                        _ => {}
                    }
                }
                Ok(input.clone())
            }
        }
        let (db, on) = projection_connection();
        db.register_scalar(
            FunctionDescriptor::scalar("fail_row", vec![BigInt], BigInt),
            Arc::new(Fail::default()),
        )
        .unwrap();
        let sql = "SELECT i, length(regexp_replace(t, '[0-9]+', 'x')), abs(i::integer),
                          length(upper(t)), fail_row(i) FROM big";
        let count = Rc::new(Cell::new(0));
        let sink = Prefix { next: count.clone(), check_length: true };
        let error = streaming(sql, Box::new(sink), || on.query(sql)).unwrap_err();
        assert_eq!(error.message(), "first error");
        assert_eq!(count.get(), 17);
    }

    #[test]
    fn real_nested_same_sql_query_restores_outer_sink_after_unwind() {
        let (_db, on) = connection();
        let sql = "SELECT i FROM stream_scope";
        let outer = Rc::new(Cell::new(0));
        let inner = Rc::new(Cell::new(0));
        streaming(sql, Box::new(Count(outer.clone())), || {
            let failed = catch_unwind(AssertUnwindSafe(|| {
                streaming(sql, Box::new(Count(inner.clone())), || {
                    assert!(on.query(sql).expect("inner query").streamed());
                    panic!("unwind the nested registration");
                });
            }));
            assert!(failed.is_err());
            assert!(on.query(sql).expect("outer query").streamed());
        });
        assert_eq!(inner.get(), 60000);
        assert_eq!(outer.get(), 60000);
    }

    #[test]
    fn a_disconnect_on_the_second_batch_does_not_replay_the_first_or_keep_the_sink() {
        struct Disconnect(Rc<Cell<usize>>);
        impl RowSink for Disconnect {
            fn start(
                &mut self,
                _: &[String],
                _: &[LogicalType],
                _: &[Option<Origin>],
            ) -> Result<()> {
                assert_eq!(self.0.replace(1), 0, "the stream starts once");
                Ok(())
            }
            fn rows(&mut self, chunk: Chunk) -> Result<()> {
                assert!(!chunk.is_empty());
                let call = self.0.replace(self.0.get() + 1);
                if call == 1 {
                    return Ok(());
                }
                assert_eq!(call, 2);
                Err(brew_common::Error::internal("client disconnected"))
            }
        }
        let (_db, on) = connection();
        let sql = "SELECT i FROM stream_scope";
        let prepared = on.prepare(sql).unwrap();
        let calls = Rc::new(Cell::new(0));
        let error = streaming(sql, Box::new(Disconnect(calls.clone())), || prepared.execute(&[]))
            .unwrap_err();
        assert!(error.to_string().contains("client disconnected"), "{error}");
        assert_eq!(calls.get(), 3);
        let result = prepared.execute(&[]).unwrap();
        assert!(!result.streamed());
        assert_eq!(result.len(), 60000);
    }

    #[test]
    fn explain_analyze_keeps_internal_rows_and_named_execute_delivers_only_final_rows() {
        let (_db, on) = connection();
        let explain = "EXPLAIN ANALYZE SELECT i FROM stream_scope";
        let explained = Rc::new(Cell::new(0));
        let plan = streaming(explain, Box::new(Count(explained.clone())), || on.query(explain))
            .expect("analyzed plan");
        assert!(!plan.is_empty());
        assert!(!plan.streamed());
        assert_eq!(explained.get(), 0, "the analyzed data is internal");
        on.execute("PREPARE scope_read AS SELECT i+$1::BIGINT FROM stream_scope")
            .expect("prepares");
        let sql = "EXECUTE scope_read(4)";
        let named = Rc::new(Cell::new(0));
        let result = streaming(sql, Box::new(Count(named.clone())), || on.execute(sql))
            .expect("named execution");
        assert!(result.streamed());
        assert_eq!(named.get(), 60000);
        let prepared = on.prepare("SELECT i+$1::BIGINT FROM stream_scope").expect("handle");
        let count = Rc::new(Cell::new(0));
        let answer = streaming(prepared.sql(), Box::new(Count(count.clone())), || {
            prepared.execute(&[brew_common::Value::BigInt(5)])
        })
        .expect("prepared execution");
        assert!(answer.streamed());
        assert_eq!(count.get(), 60000);
    }
}

#[cfg(test)]
mod drop_tests {
    use super::*;
    use brew_common::{LogicalType, Origin, Result};
    use brew_vector::Chunk;
    use std::cell::Cell;
    use std::rc::Rc;

    struct Reenter {
        database: crate::Database,
        seen: Rc<Cell<bool>>,
    }
    impl RowSink for Reenter {
        fn start(&mut self, _: &[String], _: &[LogicalType], _: &[Option<Origin>]) -> Result<()> {
            Ok(())
        }
        fn rows(&mut self, _: Chunk) -> Result<()> {
            Ok(())
        }
    }
    impl Drop for Reenter {
        fn drop(&mut self) {
            let answer = self.database.query("SELECT 42").expect("query in sink destructor");
            self.seen.set(answer.value_at(0, 0) == brew_common::Value::Integer(42));
        }
    }

    #[test]
    fn unused_sink_can_reenter_the_database_during_drop() {
        let seen = Rc::new(Cell::new(false));
        streaming(
            "never executed",
            Box::new(Reenter { database: crate::Database::new(), seen: seen.clone() }),
            || {},
        );
        assert!(seen.get());
    }
}
