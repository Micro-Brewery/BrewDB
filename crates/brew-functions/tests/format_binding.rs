//! Shared SQL and COPY registration and binding.
use std::sync::Arc;

use brew_common::{Field, LogicalType, Result, Session, Value};
use brew_functions::registry::FunctionSet;
use brew_functions::table_function::{
    ReadBindArgs, TableFunction, TableFunctionArgs, TableFunctionBindContext,
    TableFunctionRegistry, TableRegistration, WriteBindArgs, WriteOption,
};
use brew_storage::engine::{TableStorage, TxnContext, TxnId};
use brew_storage::memory_engine::MemoryTableStorage;
use brew_storage::table_scanner::ScanRequest;
use brew_vector::{Chunk, Vector};

#[derive(Debug)]
struct TestFormat {
    name: &'static str,
    aliases: &'static [&'static str],
    keys: &'static [&'static str],
}

impl TableFunction for TestFormat {
    fn name(&self) -> &str {
        self.name
    }

    fn aliases(&self) -> &[&str] {
        self.aliases
    }

    fn format_keys(&self) -> &[&str] {
        self.keys
    }

    fn bind_write(&self, args: &WriteBindArgs<'_>) -> Result<Arc<dyn TableStorage>> {
        assert_eq!(args.path, "output.example");
        assert_eq!(args.format, "example");
        assert_eq!(
            args.options.iter().map(|o| o.name.as_str()).collect::<Vec<_>>(),
            ["z", "a", "z"]
        );
        Ok(Arc::new(MemoryTableStorage::new(args.schema.to_vec())))
    }
}

fn example() -> Arc<dyn TableFunction> {
    Arc::new(TestFormat {
        name: "example_reader",
        aliases: &["example_scan"],
        keys: &["EXAMPLE", "ex"],
    })
}

#[test]
fn format_lookup_keeps_its_identity_when_declared_builtin() -> Result<()> {
    let mut registry = TableFunctionRegistry::new();
    let id = registry.register(example())?;
    registry.declare_builtin(42, "example_reader", &["example_scan"])?;
    let view = registry.snapshot();
    let (by_name, function) = view.by_name("EXAMPLE_SCAN").unwrap();
    assert_eq!(by_name, id);
    for key in ["example", "Ex"] {
        let (by_format, implementation) = view.resolve_format(key).unwrap();
        assert_eq!(by_format, id);
        assert!(Arc::ptr_eq(&function, &implementation));
        assert!(!view.contains(key));
    }
    assert!(view.resolve_format("example_scan").is_none());
    Ok(())
}

#[test]
fn conflicts_publish_neither_aliases_nor_format_keys_or_new_versions() -> Result<()> {
    let mut functions = FunctionSet::builtins(|_| Ok(()))?;
    let empty = functions.snapshot();
    let id = functions.register_table(TableRegistration::new(example())?)?;
    let published = functions.snapshot();
    assert!(empty.tables.resolve_format("example").is_none());
    assert!(!empty.tables.contains("example_scan"));
    for keys in [&["free", "EX"][..], &["example", "free"]] {
        let other = Arc::new(TestFormat { name: "second", aliases: &["other"], keys });
        assert!(functions.register_table(TableRegistration::new(other)?).is_err());
    }
    for keys in [&[""][..], &["dup", "DUP"]] {
        assert!(
            TableRegistration::new(Arc::new(TestFormat { name: "bad", aliases: &[], keys }))
                .is_err()
        );
    }
    let after = functions.snapshot();
    assert_eq!(published.expressions.version(), after.expressions.version());
    assert_eq!(published.tables.version(), after.tables.version());
    assert_eq!(published.tables.names(), after.tables.names());
    assert!(after.tables.resolve_format("free").is_none());
    assert_eq!(after.tables.resolve_format("ex").unwrap().0, id);
    Ok(())
}

#[test]
fn adapter_keeps_a_read_only_binding_and_opens_independent_scanners() -> Result<()> {
    let registry = TableFunctionRegistry::new();
    brew_functions::register_builtin_table_functions(&registry)?;
    let function = registry.get("range").unwrap();
    let session = Session::default();
    let context = TableFunctionBindContext::new(&session);
    let values = TableFunctionArgs { positional: vec![Value::BigInt(3)], ..Default::default() };
    let bound = Arc::clone(&function).bind_read(&ReadBindArgs::new(&values, context))?;
    assert!(
        function
            .bind_write(&WriteBindArgs {
                path: "output",
                format: "range",
                options: &[],
                schema: bound.schema(),
                context,
            })
            .is_err()
    );
    let txn = TxnContext::read_write(TxnId(0), 0);
    assert!(bound.create_writer(&txn).is_err());
    let open = || bound.create_scanner(&txn, &ScanRequest::default());
    assert!(!Arc::ptr_eq(&open()?, &open()?));
    assert_eq!(bound.statistics().row_count().unwrap().value(), Some(&3));
    Ok(())
}

#[test]
fn writers_do_not_share_uncommitted_rows_or_require_a_registry() -> Result<()> {
    let fields = [Field::new("id", LogicalType::BigInt)];
    let target = {
        let registry = TableFunctionRegistry::new();
        registry.register(example())?;
        let (_, function) = registry.snapshot().resolve_format("example").unwrap();
        let session = Session::default();
        let options = ["z", "a", "z"].map(|name| WriteOption {
            name: name.into(),
            text: None,
            written: None,
        });
        function.bind_write(&WriteBindArgs {
            path: "output.example",
            format: "example",
            schema: &fields,
            options: &options,
            context: TableFunctionBindContext::new(&session),
        })?
    };
    assert_eq!(target.schema(), fields);
    assert_eq!(target.revision(), 0);
    let txn = TxnContext::read_write(TxnId(1), 0);
    let chunk = Chunk::new(vec![Vector::from_values(LogicalType::BigInt, &[Value::BigInt(1)])?])?;
    let mut aborted = target.create_writer(&txn)?;
    aborted.append(&chunk)?;
    std::thread::scope(|scope| {
        let write = || -> Result<()> {
            let mut writer = target.create_writer(&txn)?;
            assert_eq!(writer.append(&chunk)?, 1);
            writer.finish()
        };
        let first = scope.spawn(write);
        let second = scope.spawn(write);
        first.join().unwrap()?;
        second.join().unwrap()
    })?;
    aborted.abort()?;
    assert_eq!(target.revision(), 2);
    assert_eq!(target.statistics().row_count().unwrap().value(), Some(&2));
    Ok(())
}
