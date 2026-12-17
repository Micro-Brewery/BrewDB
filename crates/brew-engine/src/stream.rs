//! Rows that go to the caller while the query runs.
//!
//! A query result is normally all in memory before the caller sees the first row. That is the
//! right shape for a program that embeds the database and reads the result as a value, and the
//! wrong one for a server that sends the rows on a socket: the first row waits for the last one,
//! and a result of a hundred million rows is a hundred million rows of memory. A caller that wants
//! the rows as they come gives a [`RowSink`] to [`streaming`], and the next large query of the
//! statement it names sends its rows there instead of into the result.

use std::cell::RefCell;

use brew_common::{LogicalType, Origin, Result};
use brew_vector::Chunk;

/// Takes the rows of a query while it runs.
pub trait RowSink {
    /// The columns of the result, before the first chunk and before the query runs. An error
    /// stops the query before it runs.
    ///
    /// # Errors
    ///
    /// Whatever the sink says, which becomes the error of the statement.
    fn start(
        &mut self,
        names: &[String],
        types: &[LogicalType],
        origins: &[Option<Origin>],
    ) -> Result<()>;

    /// One chunk of rows, every column flat. An error stops the query.
    ///
    /// # Errors
    ///
    /// Whatever the sink says, which becomes the error of the statement.
    fn rows(&mut self, chunk: Chunk) -> Result<()>;
}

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
        let on = db.connect();
        on.set_postgres(Arc::new(Postgres {
            advisory: Arc::default(),
            settings: brew_common::guc::Settings::new(true),
            version: "scope test".into(),
            input: None,
            backend: -93403,
            database: 1,
        }));
        (db, on)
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
