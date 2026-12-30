use std::io;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

use brew_common::{
    debug, info,
    logging::{self, Level, LogRecord, LogSite, LogValue, Logger, LoggerRegistration},
    trace,
};

#[derive(Default)]
struct Probe {
    checks: AtomicUsize,
    records: Mutex<Vec<LogRecord>>,
    flushes: AtomicUsize,
}

impl Logger for Probe {
    fn enabled(&self, site: &LogSite) -> bool {
        self.checks.fetch_add(1, Relaxed);
        site.level <= Level::Info || site.target == "detail"
    }
    fn log(&self, record: LogRecord) {
        self.records.lock().unwrap().push(record);
    }
    fn flush(&self) -> io::Result<()> {
        self.flushes.fetch_add(1, Relaxed);
        Ok(())
    }
}

#[test]
fn single_publication_lazy_arguments_and_typed_records() {
    assert!(
        std::panic::catch_unwind(|| {
            let _claim = LoggerRegistration::acquire().unwrap();
            panic!("startup failed")
        })
        .is_err()
    );
    let logger = Arc::new(Probe::default());
    let claim = LoggerRegistration::acquire().unwrap();
    assert!(LoggerRegistration::acquire().is_err());
    drop(claim);
    LoggerRegistration::acquire()
        .unwrap()
        .install(logger.clone(), Level::Debug);
    assert!(LoggerRegistration::acquire().is_err());
    let arg = || -> u32 { panic!("disabled argument") };
    trace!(target:"detail", {n:arg()}, "{}",arg());
    assert_eq!(logger.checks.load(Relaxed), 0);
    debug!("{:?}", arg());
    const SITE: u32 = 3;
    debug!(target: "detail", event_code: "READ", { n: SITE, cached: true }, "read {SITE}");
    info!("ready");
    logging::flush().unwrap();
    assert_eq!(logger.checks.load(Relaxed), 3);
    assert_eq!(logger.flushes.load(Relaxed), 1);
    let records = logger.records.lock().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].target, "detail");
    assert_eq!(records[0].event_code, Some("READ"));
    assert_eq!(records[0].message, "read 3");
    assert!(matches!(records[0].fields[0].1, LogValue::Unsigned(3)));
    assert!(matches!(records[0].fields[1].1, LogValue::Bool(true)));
    assert_eq!(records[1].target, module_path!());
    assert!(matches!(
        records[1].message,
        std::borrow::Cow::Borrowed("ready")
    ));
}
