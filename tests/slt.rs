//! The BrewDB regression corpus, exercised through the embedding API, shell and isolated runner.

use std::path::Path;
use std::time::Duration;

use brewdb_testing::brew::Brew;
use brewdb_testing::conform::{Gap, Skipped, run_path};
use brewdb_testing::engine::{Acceptance, Engine, HarnessError, Outcome};
use brewdb_testing::isolate::{Isolated, Limits, decode_run, encode_run, run_corpus};
use brewdb_testing::shard::Shard;
use brewdb_testing::shell::{Session, Shell};
use brewdb_testing::sweep;

/// How much stack a test that binds the corpus in this process is given.
///
/// A main thread gets eight megabytes and a spawned one gets two, and libtest runs each test on a
/// spawned one, so a test here starts with a quarter of what the same work gets from the shell. The
/// corpus has correlated subqueries four levels deep and binding one is a recursion, with frames a
/// debug build makes several times the size an optimized build does, and that lands the whole
/// corpus just over the two megabyte line. What it looks like when it goes over is the process
/// aborting with a stack overflow in whichever test got there first, which says nothing about which
/// file or which record, so it is worth not being near the line at all.
///
/// Eight megabytes is what the shell already runs the same corpus on, and it is a bound rather than
/// an allocation: a thread's stack is mapped lazily and the pages a run does not touch are never
/// backed. The tests that run the corpus in a subprocess do not need this, because the runner they
/// spawn does its binding on a main thread.
const ROOM: usize = 8 * 1024 * 1024;

/// Runs a test body on a thread with `ROOM` to recurse in, and fails the test the same way it
/// would have failed in place.
fn with_room(body: impl FnOnce() + Send + 'static) {
    let thread = std::thread::Builder::new()
        .name("corpus".to_owned())
        .stack_size(ROOM)
        .spawn(body)
        .expect("a thread to run the corpus on");
    if let Err(panic) = thread.join() {
        std::panic::resume_unwind(panic);
    }
}

#[test]
fn every_file_in_the_committed_corpus_passes() {
    with_room(every_file_in_the_committed_corpus_passes_body);
}

fn every_file_in_the_committed_corpus_passes_body() {
    let mut brew = Brew::new();
    let summary = run_path(&mut brew, Path::new("slt"), false).expect("the corpus is there");

    assert!(
        summary.failures.is_empty(),
        "{} of {} records failed\n{}",
        summary.failed,
        summary.attempted(),
        summary.failures.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n")
    );
    assert_eq!(summary.failed, 0, "a failure was counted without being recorded");
    assert!(summary.skipped_files.is_empty(), "{:?}", summary.skipped_files);
    assert_eq!(summary.skipped.total(), 0, "nothing here should need a directive we do not have");
    // A corpus that silently stopped being read would pass every assertion above it, so the count
    // is pinned. Raise it when a file is added, which is the point at which somebody is looking.
    assert_eq!(summary.files, 68, "the corpus gained or lost a file");
    assert_eq!(summary.passed, 1692, "the corpus gained or lost a record");
}

/// The same corpus with every optimizer pass turned off, which has to answer the same.
///
/// The strongest property in the project, and it needs no new expected outputs. Every pass is a
/// rewrite that is supposed to keep the answer, so the plan the binder produced is the right answer
/// by construction and a file that passes with the passes off and fails with them on is a pass that
/// changed an answer. `spec/09-optimizer.md` section 9.1 asks for exactly this.
///
/// It is checked both ways round. The unoptimized run has to pass the corpus on its own, which is
/// what catches a pass covering for a hole in the executor, and the two summaries have to match
/// record for record, which is what catches a pass changing an answer the corpus checks.
#[test]
fn the_corpus_answers_the_same_with_every_optimizer_pass_turned_off() {
    with_room(the_corpus_answers_the_same_with_every_optimizer_pass_turned_off_body);
}

fn the_corpus_answers_the_same_with_every_optimizer_pass_turned_off_body() {
    let mut on = Brew::new();
    let optimized = run_path(&mut on, Path::new("slt"), false).expect("the corpus is there");

    let mut off = Brew::unoptimized();
    let unoptimized = run_path(&mut off, Path::new("slt"), false).expect("the corpus is there");

    assert!(
        unoptimized.failures.is_empty(),
        "{} of {} records failed with the optimizer off\n{}",
        unoptimized.failed,
        unoptimized.attempted(),
        unoptimized.failures.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n")
    );
    assert!(unoptimized.skipped_files.is_empty(), "{:?}", unoptimized.skipped_files);
    assert_eq!(unoptimized.files, optimized.files);
    assert_eq!(unoptimized.passed, optimized.passed);
    assert_eq!(unoptimized.failed, optimized.failed);
    assert_eq!(unoptimized.failures, optimized.failures);
}

/// The same corpus once per pass, with that pass on and every other one off.
///
/// The test above says some pass changed an answer. This one says which, because every run in it
/// has exactly one rewrite in it, so a record that fails is attributed by the arrangement rather
/// than by a search afterwards. Together they are the two halves of the exit criterion in
/// `spec/09-optimizer.md` section 9.1: the pair catches a pair of passes that are only wrong
/// together, which no single pass run can see, and this one names the single pass, which the pair
/// cannot.
///
/// #102 asks for this as a nightly. It is here as well because it is cheap: ten runs of this corpus
/// is three and a half seconds, the fourteen seconds that made it a nightly was the upstream corpus,
/// and a property that can be gated per commit should be.
#[test]
fn every_optimizer_pass_on_its_own_answers_the_corpus_the_same_way() {
    with_room(every_optimizer_pass_on_its_own_answers_the_corpus_the_same_way_body);
}

fn every_optimizer_pass_on_its_own_answers_the_corpus_the_same_way_body() {
    let swept = sweep::run(Path::new("slt"), false).expect("the corpus is there");

    assert!(
        swept.clean(),
        "{}",
        swept.changed().iter().map(ToString::to_string).collect::<Vec<_>>().join("\n")
    );
    // The baseline is the other test's to fail, but a baseline that failed here would make every
    // record above it disappear off the pass lists silently, so it is worth saying out loud.
    assert!(swept.unoptimized_failures().is_empty(), "{swept}");
    // Every pass brew publishes got a run. A sweep that swept nothing is clean, and a pass list
    // this could not read would make it sweep nothing.
    assert_eq!(swept.passes(), brew::optimizers());
    assert!(swept.passes().len() > 1, "only {:?} was swept", swept.passes());
}

/// The same corpus through the shell, which is the brew somebody who is not this harness runs.
///
/// The library is one of the two ways into the engine and the binary is the other, and the drop in
/// claim is about the binary. So the corpus that says what brew can do today has to come out the
/// same way when a shell is the thing answering, within the shell's single-connection model.
/// Named connections remain covered by the full library run. Here both drivers must report
/// the same unsupported records and agree on every record they can run.
///
#[test]
fn the_shell_matches_the_library_on_single_connection_records() {
    with_room(the_shell_matches_the_library_on_single_connection_records_body);
}

fn the_shell_matches_the_library_on_single_connection_records_body() {
    let shell = Shell::brew().expect("cargo xtask conform supplies this checkout's shell");
    let mut library = SingleConnection(Brew::new());
    let through_library =
        run_path(&mut library, Path::new("slt"), false).expect("the corpus is there");

    let mut session = Session::new(shell).on_a_file();
    let summary = run_path(&mut session, Path::new("slt"), false).expect("the corpus is on");

    assert!(
        summary.failures.is_empty(),
        "{} of {} records failed through the shell\n{}",
        summary.failed,
        summary.attempted(),
        summary.failures.iter().map(ToString::to_string).collect::<Vec<_>>().join("\n")
    );
    assert_eq!(summary.skipped_files, through_library.skipped_files);
    assert_eq!(summary.skipped, through_library.skipped);
    // These records require concurrent transactions through named connections, which this
    // subprocess driver cannot provide. The full library test above still runs all of them.
    // Pin the gap and its count so any new unsupported records fail this test.
    assert_eq!(
        summary.skipped_files,
        vec![
            (
                "conflicts.test".to_owned(),
                Skipped::Changes {
                    what: "a record on connection con1".to_owned(),
                    gap: Gap::Harness,
                    records: 38,
                }
            ),
            (
                "initial_load.test".to_owned(),
                Skipped::Changes {
                    what: "a record on connection con1".to_owned(),
                    gap: Gap::Harness,
                    records: 21,
                }
            ),
            (
                "on_conflict.test".to_owned(),
                Skipped::Changes {
                    what: "a record on connection con1".to_owned(),
                    gap: Gap::Harness,
                    records: 10,
                }
            ),
            (
                "serializable_read_set.test".to_owned(),
                Skipped::Changes {
                    what: "a record on connection con1".to_owned(),
                    gap: Gap::Harness,
                    records: 64,
                }
            )
        ]
    );
    // The same corpus and the same engine, so the two ways in have to agree on the count as well
    // as on the outcome. A file the shell quietly did not read would otherwise pass every
    // assertion above this one.
    assert_eq!(summary.files, through_library.files);
    assert_eq!(summary.passed, through_library.passed);
    assert_eq!(summary.failed, through_library.failed);
}

/// Compare the shell with the library using the same connection capabilities.
/// The runner still records every unsupported directive and its unattempted records.
struct SingleConnection(Brew);

impl Engine for SingleConnection {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn version(&self) -> &str {
        self.0.version()
    }

    fn run(&mut self, sql: &str) -> Result<Outcome, HarnessError> {
        self.0.run(sql)
    }

    fn accepts(&mut self, sql: &str) -> Result<Acceptance, HarnessError> {
        self.0.accepts(sql)
    }

    fn reset(&mut self) -> Result<(), HarnessError> {
        self.0.reset()
    }
}

/// The same corpus through the isolating runner, which is how the upstream run works.
///
/// Two runners that can disagree about what passed is worse than one runner, so this pins them
/// together on a corpus where the answer is known. It also exercises the spawning, the temporary
/// files and the decoding, none of which the unit tests can reach because they do not run a
/// process.
#[test]
fn the_isolating_runner_gets_the_same_answer_as_the_one_in_this_process() {
    with_room(the_isolating_runner_gets_the_same_answer_as_the_one_in_this_process_body);
}

fn the_isolating_runner_gets_the_same_answer_as_the_one_in_this_process_body() {
    let mut brew = Brew::new();
    let inline = run_path(&mut brew, Path::new("slt"), false).expect("the corpus is there");

    let exe = std::env::var_os("BREW_COMPAT_HARNESS").expect("cargo xtask conform sets the runner");
    let limits = Limits { time: Duration::from_secs(60), ..Limits::default() };
    let apart = run_corpus(Path::new(&exe), Path::new("slt"), false, limits, Shard::whole())
        .expect("the corpus is there");

    assert!(apart.stopped.is_empty(), "{:?}", apart.stopped);
    assert_eq!(apart.files, inline.files);
    assert_eq!(apart.passed, inline.passed);
    assert_eq!(apart.failed, inline.failed);
    assert_eq!(apart.skips, inline.skipped);
    assert_eq!(apart.failures, inline.failures);
}

/// Four shards of the same corpus add up to the whole of it.
///
/// This is the property the whole sharding scheme rests on, so it is checked against a run that was
/// not sharded rather than against the sum of the parts, which would pass on a split that dropped
/// the same file from every shard.
#[test]
fn the_four_shards_of_a_corpus_add_up_to_the_corpus() {
    let exe = std::env::var_os("BREW_COMPAT_HARNESS").expect("cargo xtask conform sets the runner");
    let limits = Limits { time: Duration::from_secs(60), ..Limits::default() };
    let whole = run_corpus(Path::new(&exe), Path::new("slt"), false, limits, Shard::whole())
        .expect("the corpus is there");

    let mut merged = Isolated::default();
    for at in 1..=4 {
        let shard = Shard::parse(&format!("{at}/4")).expect("a shard");
        let part = run_corpus(Path::new(&exe), Path::new("slt"), false, limits, shard)
            .expect("the corpus is there");
        assert!(part.files < whole.files, "a quarter of eight files is not eight files");
        // Through the encoding, because that is the trip a real shard makes, over scp and back.
        merged.absorb(decode_run(&encode_run(&part)));
    }

    assert_eq!(merged.files, whole.files);
    assert_eq!(merged.passed, whole.passed);
    assert_eq!(merged.failed, whole.failed);
    assert_eq!(merged.skips, whole.skips);
    assert_eq!(merged.failures.len(), whole.failures.len());
    assert_eq!(merged.kinds, whole.kinds);
}

#[test]
fn duckdb_reproduces_the_engine_fixture() {
    let shell = Shell::duckdb().expect("cargo xtask conform requires the pinned DuckDB CLI");
    let mut session = Session::new(shell).on_a_file();
    let summary = run_path(&mut session, Path::new("slt/engine.test"), false)
        .expect("run the engine fixture on DuckDB");
    assert!(summary.failures.is_empty(), "{:?}", summary.failures);
    assert!(summary.skipped_files.is_empty(), "{:?}", summary.skipped_files);
    assert_eq!(summary.skipped.total(), 0);
    assert_eq!(summary.passed, 31);
}

#[test]
fn duckdb_reproduces_the_grouping_sets_fixture() {
    let shell = Shell::duckdb().expect("cargo xtask conform requires the pinned DuckDB CLI");
    let mut session = Session::new(shell).on_a_file();
    let summary = run_path(&mut session, Path::new("slt/grouping_sets.test"), false)
        .expect("run the grouping sets fixture on DuckDB");
    assert!(summary.failures.is_empty(), "{:?}", summary.failures);
    assert_eq!(summary.skipped.total(), 0);
    assert_eq!(summary.passed, 22, "two setup statements and twenty regression records");
}

// Plan shape is checked with the optimizer enabled. The pass sweep checks query results.
#[test]
fn rollup_combines_exported_sum_states() {
    let path = Path::new("slt/grouping_sets_sum.test_plan");
    let summary =
        run_path(&mut Brew::new(), path, false).expect("read the grouping sets plan fixture");
    assert!(summary.failures.is_empty(), "{:?}", summary.failures);
    assert_eq!(summary.skipped.total(), 0);
    assert_eq!(summary.passed, 5, "three setup statements and two plan assertions");
}

#[test]
fn duckdb_reproduces_the_transaction_write_fixtures() {
    let shell = Shell::duckdb().expect("cargo xtask conform requires the pinned DuckDB CLI");
    for file in ["slt/transaction_writes.test", "slt/insert_atomicity.test"] {
        let mut session = Session::new(shell.clone()).on_a_file();
        let summary = run_path(&mut session, Path::new(file), false).expect("run write fixture");
        assert!(summary.failures.is_empty(), "{file}: {:?}", summary.failures);
        assert!(summary.skipped_files.is_empty(), "{file}: {:?}", summary.skipped_files);
        assert_eq!(summary.skipped.total(), 0, "{file}");
        assert!(summary.passed > 0, "{file}");
    }
}
