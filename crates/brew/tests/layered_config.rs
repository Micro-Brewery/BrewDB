//! Configuration ownership and the statement boundary.
use brew::config::{ALL, ConfigKey, Scope};
use brew::{Database, DatabaseConfig, GlobalConfig, QueryConfig, Runtime, SessionConfig, Value};

#[test]
fn one_runtime_two_databases_and_private_queries() {
    let runtime = Runtime::new(
        GlobalConfig::new().with_setting("threads", 2).with_setting("TimeZone", "UTC"),
    )
    .unwrap();
    let db = runtime
        .open(
            ":memory:",
            DatabaseConfig::new()
                .with_setting("worker_threads", 3)
                .with_setting("TimeZone", "Europe/Paris"),
        )
        .unwrap();
    let other = runtime.open(":memory:", DatabaseConfig::new()).unwrap();
    let connection = db
        .connect_with(
            SessionConfig::new().with_setting("threads", 4).with_setting("TimeZone", "Asia/Tokyo"),
        )
        .unwrap();

    let sql = "select current_setting('TimeZone'), current_setting('threads')";
    let rows = connection
        .query_with(
            sql,
            QueryConfig::new()
                .with_setting("TimeZone", "Asia/Shanghai")
                .with_setting("worker_threads", 5),
        )
        .unwrap();
    assert_eq!(rows.value_at(0, 0), Value::Varchar("Asia/Shanghai".into()));
    assert_eq!(rows.value_at(0, 1).to_string(), "5");
    let session = connection.query(sql).unwrap();
    assert_eq!(session.value_at(0, 0), Value::Varchar("Asia/Tokyo".into()));
    assert_eq!(session.value_at(0, 1).to_string(), "4");

    let saved = connection.config_snapshot();
    let info = saved.explain("worker_threads").unwrap();
    assert_eq!(info.source, Some(Scope::Session));
    assert_eq!(
        info.inputs,
        vec![(Scope::Global, "2"), (Scope::Database, "3"), (Scope::Session, "4")]
    );
    db.execute("set global threads = 6").unwrap();
    assert_eq!(db.config().threads(), 6);
    assert_eq!(other.config().threads(), 2);
    assert_eq!(other.setting("TimeZone").unwrap(), "UTC");
    db.execute("reset global worker_threads").unwrap();
    assert_eq!(db.config().threads(), 3);
    assert_eq!(saved.text("threads").unwrap(), "4");
    assert_eq!(db.setting("TimeZone").unwrap(), "Europe/Paris");
}

#[test]
fn rejected_set_keeps_old_override_and_reset_reveals_latest_database_value() {
    let db = Database::new();
    let c = db.connect();
    c.execute("set integer_division=true").unwrap();
    let query = c.prepare("select current_setting('integer_division')").unwrap();
    assert_eq!(query.value(&[]).unwrap(), Value::Boolean(true));
    assert!(c.execute("set integer_division='invalid'").is_err());
    db.execute("set global integer_division=false").unwrap();
    assert_eq!(query.value(&[]).unwrap(), Value::Boolean(true));
    c.execute("reset integer_division").unwrap();
    assert_eq!(query.value(&[]).unwrap(), Value::Boolean(false));
    assert!(
        c.query_with("select 1", QueryConfig::new().with_setting("commit_sync", "none")).is_err()
    );
    assert!(c.query_with("select 1; select 2", QueryConfig::new()).is_err());
    assert!(
        c.query_with(
            "select * from missing_table",
            QueryConfig::new().with_setting("integer_division", true)
        )
        .is_err()
    );
    assert_eq!(query.value(&[]).unwrap(), Value::Boolean(false));
    assert_eq!(
        c.execute("set integer_division=true; select current_setting('integer_division')")
            .unwrap()
            .value_at(0, 0),
        Value::Boolean(true)
    );
}

#[test]
fn registered_extension_obeys_scope_precedence_and_cannot_shadow_aliases() {
    const KEY: ConfigKey<u64> = ConfigKey::new("extension.chunk_rows");
    let runtime = Runtime::with_registry(GlobalConfig::new().with_setting(KEY.0, 10), |r| {
        r.register(
            KEY,
            ALL,
            &["ext_rows"],
            8,
            |v| brew::config::size_of(v, KEY.0),
            ToString::to_string,
        )
    })
    .unwrap();
    let db = runtime.open(":memory:", DatabaseConfig::new().with_setting("EXT_ROWS", 12)).unwrap();
    assert_eq!(*db.config_snapshot().get(KEY).unwrap(), 12);
    let c = db.connect();
    let sql = "select current_setting('extension.chunk_rows')";
    assert_eq!(c.value(sql).unwrap(), Value::UBigInt(12));
    c.execute("set session ext_rows = 22").unwrap();
    assert_eq!(c.value("show ext_rows").unwrap(), Value::Varchar("22".into()));
    assert_eq!(c.value(sql).unwrap(), Value::UBigInt(22));
    assert_eq!(db.value(sql).unwrap(), Value::UBigInt(12));
    let row = c.query("select value, input_type, scope from duckdb_settings() where name = 'extension.chunk_rows'").unwrap();
    assert_eq!(row.value_at(0, 0).to_string(), "22");
    assert_eq!(row.value_at(0, 1).to_string(), "UBIGINT");
    assert_eq!(row.value_at(0, 2).to_string(), "LOCAL");
    let one = c.query_with(sql, QueryConfig::new().with_setting("ext_rows", 7)).unwrap();
    assert_eq!(one.value_at(0, 0), Value::UBigInt(7));
    db.execute("set global ext_rows = 18").unwrap();
    assert_eq!(c.value(sql).unwrap(), Value::UBigInt(22));
    c.execute("reset session ext_rows").unwrap();
    assert_eq!(c.value(sql).unwrap(), Value::UBigInt(18));
    assert!(
        Runtime::with_registry(GlobalConfig::new(), |r| {
            r.register(KEY, ALL, &["MAX_MEMORY"], 0, |_| Ok(1), ToString::to_string)
        })
        .is_err()
    );
}

#[test]
fn shared_memory_cap_bounds_sibling_databases_and_releases_on_drop() {
    let runtime = Runtime::new(
        GlobalConfig::new().with_setting("memory_cap", "1MiB").with_setting("thread_cap", 3),
    )
    .unwrap();
    let a = runtime
        .open(
            ":memory:",
            DatabaseConfig::new().with_setting("threads", 10).with_setting("max_memory", "2MiB"),
        )
        .unwrap();
    let b = runtime.open(":memory:", DatabaseConfig::new()).unwrap();
    assert_eq!(a.config().threads(), 3);
    assert_eq!(a.memory().limit(), Some(1 << 20));
    assert_eq!(a.setting("max_memory").unwrap(), a.setting("memory_limit").unwrap());
    let held = a.memory().reserve(900_000).unwrap();
    assert!(b.memory().reserve(200_000).is_err());
    assert_eq!(b.memory().used(), 0);
    drop(held);
    assert!(b.memory().reserve(200_000).is_ok());
}

#[test]
fn startup_settings_and_query_budgets_have_different_lifetimes() {
    let runtime = Runtime::new(
        GlobalConfig::new().with_setting("read_only", true).with_setting("threads", 4),
    )
    .unwrap();
    let db = runtime
        .open(
            ":memory:",
            DatabaseConfig::new()
                .with_setting("read_only", false)
                .with_setting("mirror_rows", 123)
                .with_setting("query_timeout", "10000ms"),
        )
        .unwrap();
    assert!(!db.config().read_only());
    assert_eq!(db.config().mirror_rows(), 123);
    assert_eq!(db.config().query_timeout(), Some(std::time::Duration::from_secs(10)));
    assert!(db.execute("set read_only = true").is_err());
    assert!(db.connect_with(SessionConfig::new().with_setting("read_only", true)).is_err());
    assert!(db.execute("set thread_cap = 5").is_err());
    assert!(db.execute("reset memory_cap").is_err());
    let c = db.connect_with(SessionConfig::new().with_setting("threads", 2)).unwrap();
    let sql = "select sum(i) from range(1000) t(i)";
    let first = c
        .query_with(
            sql,
            QueryConfig::new().with_setting("threads", 3).with_setting("memory_limit", "64MiB"),
        )
        .unwrap();
    let metrics = first.metrics().unwrap();
    assert_eq!(metrics.settings.threads, 3);
    assert_eq!(metrics.settings.memory_limit, Some(64 << 20));
    assert_eq!(c.query(sql).unwrap().metrics().unwrap().settings.threads, 2);
    assert_eq!(db.query(sql).unwrap().metrics().unwrap().settings.threads, 4);
}

#[test]
fn executing_a_named_statement_with_overrides_preserves_its_cached_plan() {
    let db = Database::new();
    db.execute("prepare read_setting as select current_setting('integer_division')").unwrap();
    let sql = "execute read_setting";
    assert_eq!(db.query(sql).unwrap().value_at(0, 0), Value::Boolean(false));
    let result =
        db.query_with(sql, QueryConfig::new().with_setting("integer_division", true)).unwrap();
    assert_eq!(result.value_at(0, 0), Value::Boolean(true));
    assert_eq!(db.query(sql).unwrap().value_at(0, 0), Value::Boolean(false));
}

#[test]
fn optimizer_pragmas_override_the_database_default_for_one_session() {
    let db = Database::new();
    let a = db.connect();
    let b = db.connect();
    let sql = "SELECT 1 + 2";
    let folded = a.plan(sql).unwrap();
    let before = a.config_snapshot();
    a.execute("PRAGMA disable_optimizer").unwrap();
    let unfolded = a.plan(sql).unwrap();
    assert!(unfolded.contains("\"+\""));
    assert_eq!(before.text("enable_optimizer").unwrap(), "true");
    assert_eq!(a.config_snapshot().source("enable_optimizer").unwrap(), Some(Scope::Session));
    assert_eq!(b.plan(sql).unwrap(), folded);
    assert!(a.execute("SET SESSION enable_optimizer = 'invalid'").is_err());
    assert_eq!(a.plan(sql).unwrap(), unfolded);
    // The list is global. The two upstream-only names leave folding enabled on b.
    a.execute("SET disabled_optimizers = 'projection_placement,redundant_order_keys'").unwrap();
    assert_eq!(b.plan(sql).unwrap(), folded);
    assert_eq!(a.plan(sql).unwrap(), unfolded);
    b.execute("SET disabled_optimizers = 'redundant_order_keys,expression_rewriter'").unwrap();
    assert_eq!(b.plan(sql).unwrap(), unfolded);
    assert!(a.execute("SET disabled_optimizers = 'top_n,no_such_pass'").is_err());
    assert_eq!(
        a.config_snapshot().text("disabled_optimizers").unwrap(),
        "expression_rewriter,redundant_order_keys"
    );
    a.execute("PRAGMA enable_optimizer").unwrap();
    assert_eq!(a.plan(sql).unwrap(), unfolded);
    a.execute("RESET disabled_optimizers").unwrap();
    assert_eq!(a.plan(sql).unwrap(), folded);
    b.execute("SET enable_optimizer = false").unwrap();
    assert_eq!(b.plan(sql).unwrap(), unfolded);
    assert_eq!(a.plan(sql).unwrap(), folded);
    a.execute("RESET SESSION enable_optimizer").unwrap();
    assert_eq!(a.plan(sql).unwrap(), unfolded);
}

#[test]
fn prepared_queries_use_the_current_optimizer_setting() {
    let db = Database::new();
    db.execute("CREATE SEQUENCE calls").unwrap();
    let sql = "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<$1)
               SELECT nextval('calls') FROM t LIMIT 1 OFFSET 1";
    let prepared = db.prepare(sql).unwrap();
    let run = || prepared.value(&[Value::Integer(6)]).unwrap();
    // The limit stops the recursion after two rows only with limit pushdown.
    assert_eq!(run(), Value::BigInt(2));
    db.execute("PRAGMA disable_optimizer").unwrap();
    assert_eq!(run(), Value::BigInt(4));
    assert_eq!(run(), Value::BigInt(10));
    db.execute("PRAGMA enable_optimizer").unwrap();
    assert_eq!(run(), Value::BigInt(16));
    assert_eq!(run(), Value::BigInt(18));
}

#[test]
fn local_sql_and_pragma_writes_stay_on_the_connection() {
    let db = Database::new();
    let a = db.connect();
    let b = db.connect();
    let sql = "select current_setting('enable_profiling')";
    a.execute("set session enable_profiling = 'json'").unwrap();
    assert_eq!(a.value(sql).unwrap(), Value::Varchar("json".into()));
    assert_eq!(b.value(sql).unwrap(), Value::Null);
    assert_eq!(a.config_snapshot().source("enable_profiling").unwrap(), Some(Scope::Session));
    a.execute("reset enable_profiling").unwrap();
    assert_eq!(a.value(sql).unwrap(), Value::Null);
    a.execute("pragma enable_profiling").unwrap();
    assert_eq!(a.value(sql).unwrap(), Value::Varchar("query_tree".into()));
    assert_eq!(b.value(sql).unwrap(), Value::Null);
    let c = db.connect_with(SessionConfig::new().with_setting("enable_profiling", "json")).unwrap();
    let q = c
        .query_with(sql, QueryConfig::new().with_setting("enable_profiling", "query_tree"))
        .unwrap();
    assert_eq!(q.value_at(0, 0), Value::Varchar("query_tree".into()));
    assert_eq!(c.value(sql).unwrap(), Value::Varchar("json".into()));
}

#[test]
fn search_path_has_one_connection_owner_for_sql_catalog_and_snapshots() {
    let db = Database::new();
    db.execute("create schema other; create table t(i int); insert into t values (1)").unwrap();
    let a = db.connect();
    let b = db.connect();
    let old = a.config_snapshot();
    a.execute("set session schema='other'; create table t(i int); insert into t values (2)")
        .unwrap();
    assert!(a.plan("select i from t").unwrap().contains("memory.other.t"));
    assert!(b.plan("select i from t").unwrap().contains("memory.main.t"));
    let only =
        a.query_with("select i from t", QueryConfig::new().with_setting("schema", "main")).unwrap();
    assert_eq!(only.value_at(0, 0), Value::Integer(1));
    let current = a.config_snapshot();
    assert_eq!(old.text("schema").unwrap(), "main");
    assert_eq!(current.text("schema").unwrap(), "other");
    assert_eq!(current.text("search_path").unwrap(), "other");
    assert_eq!(a.value("select i from t").unwrap(), Value::Integer(2));
    assert_eq!(b.value("select i from t").unwrap(), Value::Integer(1));
    assert_eq!(a.value("show schema").unwrap().to_string(), "other");
    assert_eq!(
        a.value("select value from duckdb_settings() where name='schema'").unwrap().to_string(),
        "other"
    );
    assert!(a.execute("set schema='missing'").is_err());
    assert_eq!(b.value("select current_schema()").unwrap().to_string(), "main");
    let c =
        db.connect_with(SessionConfig::new().with_setting("search_path", "other,main")).unwrap();
    assert_eq!(c.value("select i from t").unwrap(), Value::Integer(2));
    assert!(db.connect_with(SessionConfig::new().with_setting("schema", "missing")).is_err());
    a.execute("reset search_path").unwrap();
    assert_eq!(a.value("select i from t").unwrap(), Value::Integer(1));
    assert_eq!(a.config_snapshot().source("schema").unwrap(), None);
    c.execute("drop schema other cascade").unwrap();
    assert_eq!(c.config_snapshot().text("schema").unwrap(), "main");
    assert_eq!(c.value("select i from t").unwrap(), Value::Integer(1));
}

#[test]
fn bulk_load_uses_the_connections_search_path_and_defaults() {
    let db = Database::new();
    db.execute("create schema other; create table t(i int); create table other.t(i int, n bigint default current_setting('threads'))").unwrap();
    let c = db
        .connect_with(
            SessionConfig::new().with_setting("threads", 2).with_setting("schema", "other"),
        )
        .unwrap();
    let target = c.load_target(&["t"]).unwrap();
    c.execute("begin").unwrap();
    c.load(&target, &[0], vec![vec![Value::Integer(9)]], 1).unwrap();
    c.execute("commit").unwrap();
    assert_eq!(db.value("select n from other.t").unwrap(), Value::BigInt(2));
    assert_eq!(db.value("select count(*) from t").unwrap(), Value::BigInt(0));
}

#[test]
fn appender_resolves_the_target_and_defaults_in_one_session_snapshot() {
    let db = Database::new();
    db.execute("set threads = 2; create schema other; create table t(i int); create table other.t(i int, n bigint default current_setting('threads'))").unwrap();
    let c = db.connect_with(SessionConfig::new().with_setting("schema", "other")).unwrap();
    let mut appender = c.appender("t").unwrap();
    c.execute("reset schema; set threads = 3").unwrap();
    assert_eq!(c.value("select current_setting('threads')").unwrap(), Value::BigInt(3));
    appender.append(Value::Integer(7)).unwrap();
    appender.append_default().unwrap();
    appender.end_row().unwrap();
    appender.close().unwrap();
    assert_eq!(db.value("select n from other.t").unwrap(), Value::BigInt(2));
    assert_eq!(db.value("select count(*) from t").unwrap(), Value::BigInt(0));
}

#[test]
fn prepared_inserts_and_schema_drops_follow_the_connection_path() {
    let db = Database::new();
    let other = db.connect();
    db.execute("create schema s; create table t(id bigint primary key); create table s.t(id bigint primary key)").unwrap();
    let insert = db.prepare("insert into t values (?)").unwrap();
    insert.execute(&[Value::BigInt(1)]).unwrap();
    db.execute("set schema = s").unwrap();
    assert_eq!(db.setting("schema").unwrap(), "s");
    assert_eq!(db.config_snapshot().text("search_path").unwrap(), "s");
    assert_eq!(other.value("select current_schema()").unwrap().to_string(), "main");
    insert.execute(&[Value::BigInt(2)]).unwrap();
    assert_eq!(db.value("select id from t").unwrap(), Value::BigInt(2));
    assert_eq!(other.value("select id from t").unwrap(), Value::BigInt(1));
    db.execute("reset search_path").unwrap();
    assert_eq!(db.config_snapshot().source("schema").unwrap(), None);
    db.execute("set schema='s'").unwrap();
    other.execute("drop schema s cascade").unwrap();
    assert_eq!(db.config_snapshot().text("schema").unwrap(), "main");
    assert_eq!(db.value("select id from t").unwrap(), Value::BigInt(1));
}

#[test]
fn sql_variables_follow_the_connection_across_layer_changes() {
    let db = Database::new();
    let a = db.connect();
    let b = db.connect();
    let sql = "select getvariable('v')";
    a.execute("set variable v = 42; set session integer_division = true").unwrap();
    b.execute("set global threads = 1").unwrap();
    assert_eq!(b.value(sql).unwrap(), Value::Null);
    assert_eq!(a.value(sql).unwrap(), Value::Integer(42));
    a.execute("reset session integer_division").unwrap();
    let q = a.query_with(sql, QueryConfig::new().with_setting("threads", 2)).unwrap();
    assert_eq!(q.value_at(0, 0), Value::Integer(42));
    a.execute("reset variable v").unwrap();
    assert_eq!(a.value(sql).unwrap(), Value::Null);
}

#[test]
fn changing_paths_reuses_the_same_catalog_and_does_not_change_its_version() {
    let db = Database::new();
    db.execute("create schema s; create table t(i int); create table s.t(i int); insert into t values (1); insert into s.t values (2)").unwrap();
    let metadata = || {
        db.with_catalog(|catalog| {
            (std::ptr::from_ref(catalog), catalog.generation(), catalog.shape())
        })
    };
    let original = metadata();
    db.execute("use s").unwrap();
    assert_eq!(metadata(), original);
    assert_eq!(db.value("select i from t").unwrap(), Value::Integer(2));
    let one = db
        .query_with("select i from t", QueryConfig::new().with_setting("search_path", "main,s"))
        .unwrap();
    assert_eq!(one.value_at(0, 0), Value::Integer(1));
    assert_eq!(metadata(), original);
    assert!(db.execute("set search_path = 'unknown'").is_err());
    assert_eq!(db.setting("schema").unwrap(), "s");
    db.execute("reset schema").unwrap();
    assert_eq!(metadata(), original);
    assert_eq!(db.value("select i from t").unwrap(), Value::Integer(1));
}

#[test]
fn prepared_reads_and_updates_rebind_to_the_current_path() {
    let db = Database::new();
    db.execute("create schema s; create table t(id bigint primary key, v bigint); create table s.t(id bigint primary key, v bigint); insert into t values (1, 10); insert into s.t values (1, 20)").unwrap();
    let get = db.prepare("select v from t where id = ?").unwrap();
    let update = db.prepare("update t set v = ? where id = ?").unwrap();
    let key = Value::BigInt(1);
    for (path, before, after) in [("main", 10, 11), ("s", 20, 21), ("main", 11, 12)] {
        db.execute(&format!("set search_path = '{path}'")).unwrap();
        assert_eq!(get.value(std::slice::from_ref(&key)).unwrap(), Value::BigInt(before));
        update.execute(&[Value::BigInt(after), key.clone()]).unwrap();
        assert_eq!(get.value(std::slice::from_ref(&key)).unwrap(), Value::BigInt(after));
    }
    assert_eq!(db.value("select v from s.t").unwrap(), Value::BigInt(21));
}

#[test]
fn search_path_selects_macros_sequences_and_system_table_rows() {
    let db = Database::new();
    db.execute("create schema s; create table in_main(i int); create table s.in_s(i int); create macro pick() as 1; create macro s.pick() as 2; create sequence seq start 10; create sequence s.seq start 20").unwrap();
    let c = db.connect_with(SessionConfig::new().with_setting("schema", "s")).unwrap();
    assert_eq!(c.value("select pick()").unwrap(), Value::Integer(2));
    assert_eq!(c.value("select nextval('seq')").unwrap(), Value::BigInt(20));
    assert_eq!(c.value("show tables").unwrap().to_string(), "in_s");
    assert_eq!(db.value("select pick()").unwrap(), Value::Integer(1));
    assert_eq!(db.value("select nextval('seq')").unwrap(), Value::BigInt(10));
    assert_eq!(db.value("show tables").unwrap().to_string(), "in_main");
}

#[test]
fn detaching_another_connections_active_database_reconciles_its_path() {
    let db = Database::new();
    db.execute("attach ':memory:' as other").unwrap();
    let c = db.connect();
    c.execute("use other").unwrap();
    assert!(c.execute("detach other").is_err());
    assert_eq!(c.value("select current_database()").unwrap().to_string(), "other");
    db.execute("detach other").unwrap();
    assert_eq!(c.value("select current_database()").unwrap().to_string(), "memory");
    assert_eq!(c.config_snapshot().text("search_path").unwrap(), "");
}

#[test]
fn unqualified_ddl_uses_the_path_and_preserves_same_named_objects_elsewhere() {
    let db = Database::new();
    db.execute("create schema s; create table t(i int); create index ix on t(i); use s; create table t(i int); create index ix on t(i)").unwrap();
    db.execute("drop index ix").unwrap();
    let sql = "select schema_name from duckdb_indexes() where index_name = 'ix'";
    assert_eq!(db.value(sql).unwrap().to_string(), "main");
    db.execute("drop table t").unwrap();
    assert_eq!(db.table_len("main.t").unwrap(), 0);
    assert!(db.table_len("s.t").is_err());
}

#[test]
fn aggregate_detection_uses_the_same_macro_as_expansion() {
    let db = Database::new();
    db.execute(
        "create schema s; create table t(i int); insert into t values (1), (2);
        create macro pick(x) as sum(x); create macro s.pick(x) as x + 1",
    )
    .unwrap();
    let c = db.connect();
    c.execute("set search_path = 's'").unwrap();
    c.execute("update t set i = pick(i)").unwrap();
    assert_eq!(db.value("select pick(i) from t").unwrap().to_string(), "5");
    assert!(c.execute("update t set i = main.pick(i)").is_err());
    db.execute("update t set i = s.pick(i)").unwrap();
}

#[test]
fn plan_requires_one_query_and_rejects_session_commands() {
    let db = Database::new();
    assert!(db.plan("").is_err());
    assert!(db.plan("select 1; select 2").is_err());
    for sql in ["CREATE TABLE should_not_exist(i INT)", "CALL enable_logging()"] {
        let error = db.plan(sql).unwrap_err();
        assert!(error.message().contains("not a query"), "{sql}: {error}");
    }
    db.execute("CREATE TABLE should_not_exist(i INT)").unwrap();
}
