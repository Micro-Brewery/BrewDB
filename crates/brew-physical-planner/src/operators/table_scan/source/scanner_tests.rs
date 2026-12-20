use super::*;
use brew_storage::table_scanner::MorselPlan;
use std::thread;

#[derive(Debug, Default)]
struct RecordingScanner {
    fail: bool,
    hints: Mutex<Vec<ScanHints>>,
    opened: AtomicUsize,
    dropped: Arc<AtomicUsize>,
}

impl TableScanner for RecordingScanner {
    fn name(&self) -> &'static str {
        "recording"
    }

    fn schema(&self) -> &[Field] {
        &[]
    }

    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
        self.hints.lock().unwrap().push(*hints);
        if self.fail {
            return Err(Error::catalog("preparation failed"));
        }
        Ok(MorselPlan { max_threads: hints.max_threads, morsel_count: None, estimated_rows: None })
    }

    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        self.opened.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(Local { dropped: self.dropped.clone(), step: 0 }))
    }
}

#[derive(Debug)]
struct Local {
    dropped: Arc<AtomicUsize>,
    step: usize,
}

impl Drop for Local {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }
}

impl LocalScanCursor for Local {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
        use ScanStatus::{Blocked, Finished, HaveMore};
        let (status, rows) =
            [(HaveMore, 0), (Blocked, 0), (Blocked, 2), (HaveMore, 1), (Finished, 0)][self.step];
        self.step += 1;
        *out = Chunk::with_rows(Vec::new(), rows)?;
        Ok(status)
    }
}

fn failing() -> (Arc<RecordingScanner>, ScannerCursor<'static>) {
    let source = Arc::new(RecordingScanner { fail: true, ..Default::default() });
    let scan = ScannerCursor::new(source.clone(), 0, &BoundSchema::empty(), vec![]);
    (source, scan)
}

#[test]
fn first_read_cannot_open_a_local_after_prepare_fails() {
    let (source, scan) = failing();
    let mut out = Chunk::with_rows(vec![], 2).unwrap();
    let mut work = Morsel::new(0, 0, 1);
    let result = scan.read(&mut work, &mut out);
    assert_eq!(*source.hints.lock().unwrap(), [ScanHints::default()]);
    assert_eq!(source.opened.load(Ordering::Relaxed), 0, "{result:?}");
    assert_eq!(result, Err(Error::catalog("preparation failed")));
    assert!(work.is_drained() && out.is_empty());
    assert_eq!(scan.read(&mut work, &mut out), Ok(Progress::Done));
}

#[test]
fn one_claim_reports_the_same_prepare_error_on_every_copy() {
    let (source, scan) = failing();
    let claims = thread::scope(|s| {
        let workers = (0..4)
            .map(|_| {
                s.spawn(|| {
                    assert_eq!(scan.morsels(4, 7), Some(1));
                    scan.morsel()
                })
            })
            .collect::<Vec<_>>();
        workers.into_iter().filter_map(|w| w.join().unwrap()).collect::<Vec<_>>()
    });
    assert_eq!(claims.len(), 1);
    let results = thread::scope(|s| {
        let workers = (0..4)
            .map(|_| {
                s.spawn(|| {
                    let mut work = claims[0];
                    scan.read(&mut work, &mut Chunk::empty(&[]))
                })
            })
            .collect::<Vec<_>>();
        workers.into_iter().map(|w| w.join().unwrap()).collect::<Vec<_>>()
    });
    assert_eq!(source.opened.load(Ordering::Relaxed), 0, "{results:?}");
    assert_eq!(results, vec![Err(Error::catalog("preparation failed")); 4]);
    assert_eq!(
        *source.hints.lock().unwrap(),
        [ScanHints { max_threads: 4, pipeline_weight: 7, target_morsel_rows: 0 }]
    );
}

#[test]
fn row_numbers_span_empty_and_blocked_batches_in_order() {
    let source = Arc::new(RecordingScanner::default());
    let schema = BoundSchema::numbered(vec![Field::new(FILE_ROW_NUMBER, LogicalType::BigInt)], 0);
    let scan = ScannerCursor::new(source.clone(), 0, &schema, vec![None]);
    assert_eq!(scan.morsels(8, 3), Some(1));
    let mut work = scan.morsel().unwrap();
    assert!(scan.morsel().is_none());
    assert_eq!(source.opened.load(Ordering::Relaxed), 0);
    let mut out = Chunk::with_rows(vec![], 1).unwrap();
    let mut numbers = Vec::new();
    for expected in [&[][..], &[], &[0, 1], &[2]] {
        assert_eq!(scan.read(&mut work, &mut out), Ok(Progress::More));
        assert_eq!(out.len(), expected.len());
        if !out.is_empty() {
            let column = out.column(0).unwrap();
            assert_eq!(column.logical_type(), &LogicalType::BigInt);
            assert!(column.none_null());
            assert!(column.signed_block(&mut numbers));
            assert_eq!(numbers, expected);
        }
        assert_eq!(source.dropped.load(Ordering::Relaxed), 0);
    }
    assert_eq!(scan.read(&mut work, &mut out), Ok(Progress::Done));
    assert!(work.is_drained() && out.is_empty());
    assert_eq!(source.opened.load(Ordering::Relaxed), 1);
    assert_eq!(source.dropped.load(Ordering::Relaxed), 1);
    assert_eq!(
        *source.hints.lock().unwrap(),
        [ScanHints { pipeline_weight: 3, ..Default::default() }]
    );
}

#[test]
fn early_stop_releases_only_the_locals_that_started() {
    let source = Arc::new(RecordingScanner::default());
    let scan = ScannerCursor::new(source.clone(), 0, &BoundSchema::empty(), vec![]);
    assert_eq!(scan.morsels(3, 0), Some(3));
    assert_eq!(scan.morsels(8, 5), Some(3));
    for _ in 0..2 {
        let mut work = scan.morsel().unwrap();
        assert_eq!(scan.read(&mut work, &mut Chunk::empty(&[])), Ok(Progress::More));
    }
    drop(scan);
    assert_eq!(*source.hints.lock().unwrap(), [ScanHints { max_threads: 3, ..Default::default() }]);
    assert_eq!(source.opened.load(Ordering::Relaxed), 2);
    assert_eq!(source.dropped.load(Ordering::Relaxed), 2);
}

#[test]
fn standalone_reports_preparation_at_binding() {
    for fail in [true, false] {
        let source = Arc::new(RecordingScanner { fail, ..Default::default() });
        let table = crate::TableScan::from_scanner(source.clone(), 0).unwrap();
        let result = ScannerCursor::standalone(source.clone(), &table);
        if fail {
            assert_eq!(result.unwrap_err(), Error::catalog("preparation failed"));
        } else {
            assert_eq!(result.unwrap().morsels(4, 2), Some(1));
        }
        assert_eq!(*source.hints.lock().unwrap(), [ScanHints::default()]);
        assert_eq!(source.opened.load(Ordering::Relaxed), 0);
    }
}
