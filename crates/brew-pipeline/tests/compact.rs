use brew_common::seam::{Context, SeamId, Settings};
use brew_common::{Field, LogicalType, Value};
use brew_vector::{Chunk, Data, Selection, Vector};

use brew_pipeline::{Compaction, Copied, Gauge, compaction, narrow};

/// A chunk of `columns` integer columns and `rows` rows.
fn chunk(columns: usize, rows: usize) -> Chunk {
    let values: Vec<i32> = (0..rows as i32).collect();
    let built: Vec<Vector> = (0..columns)
        .map(|_| {
            Vector::flat(LogicalType::Integer, Data::Int32(values.clone().into()))
                .expect("integers are an i32 layout")
        })
        .collect();
    Chunk::with_rows(built, rows).expect("every column is the same length")
}

/// The first `kept` rows of `rows`.
fn first(kept: usize) -> Selection {
    Selection::from_predicate(kept, |_| true)
}

fn strategy(name: &str) -> &'static dyn Compaction {
    // The registry outlives the test, which is what a strategy reference out of one needs.
    let registry = Box::leak(Box::new(compaction()));
    registry.by_name(name).expect("the registry has this one")
}

#[test]
fn the_registry_has_the_three_the_milestone_asked_for() {
    let registry = compaction();
    assert_eq!(registry.names(), vec!["never", "fixed-threshold", "learned-gain"]);
    assert_eq!(registry.reference().name(), "never");
    assert_eq!(registry.default().name(), "never");
}

#[test]
fn the_default_is_the_one_that_copies_nothing() {
    let settings = Settings::new();
    let context = Context::new(SeamId::ChunkCompaction, &settings);
    let registry = compaction();
    let chosen = registry.choose(&context).expect("something is applicable");
    assert_eq!(chosen.name(), "never");
}

#[test]
fn a_nested_column_leaves_only_the_one_that_copies_nothing() {
    let mut settings = Settings::new();
    settings.pin(SeamId::ChunkCompaction, "fixed-threshold");
    let types = [LogicalType::array(LogicalType::Integer, 3)];
    let context = Context::new(SeamId::ChunkCompaction, &settings).with_types(&types);
    let registry = compaction();
    assert!(registry.choose(&context).is_err(), "a pin to something that cannot run is an error");

    let settings = Settings::new();
    let context = Context::new(SeamId::ChunkCompaction, &settings).with_types(&types);
    let chosen = registry.choose(&context).expect("the reference handles everything");
    assert_eq!(chosen.name(), "never");
}

/// A list was in the group above until #302 and this is the test that says it left.
///
/// The distinction is worth a test of its own rather than a line in the one above, because the
/// reason a list can be copied now is not that somebody widened the guard. It is that a gather of a
/// list column moves the entries and shares the child, which makes it the cheapest gather here
/// rather than an impossible one, and a guard that still refused it would send every plan with a
/// list column in it to the reference for nothing.
#[test]
fn a_list_column_can_be_copied_out_since_a_gather_of_one_shares_its_child() {
    let mut settings = Settings::new();
    settings.pin(SeamId::ChunkCompaction, "fixed-threshold");
    let types = [LogicalType::list(LogicalType::Integer)];
    let context = Context::new(SeamId::ChunkCompaction, &settings).with_types(&types);
    let registry = compaction();
    let chosen = registry.choose(&context).expect("a list can be gathered");
    assert_eq!(chosen.name(), "fixed-threshold");
}

/// A struct left the group in #594, and for a different reason than a list did.
///
/// A gather of a list column is eight bytes a row whatever is in it, and a gather of a struct column
/// is a gather of every field, so the two are both allowed here and only one of them is cheap. The
/// guard's job is whether a gather is possible at all, and how much a wide row costs is the cost
/// model's job, so this passing and the list one passing do not mean the same thing.
#[test]
fn a_struct_column_can_be_copied_out_and_costs_what_its_fields_cost() {
    let mut settings = Settings::new();
    settings.pin(SeamId::ChunkCompaction, "fixed-threshold");
    let types = [LogicalType::Struct(vec![
        Field::new("a", LogicalType::Integer),
        Field::new("b", LogicalType::Varchar),
    ])];
    let context = Context::new(SeamId::ChunkCompaction, &settings).with_types(&types);
    let registry = compaction();
    let chosen = registry.choose(&context).expect("a struct can be gathered");
    assert_eq!(chosen.name(), "fixed-threshold");
}

/// Both narrowings answer with the same rows, which is the whole of what correctness means
/// here. One of them holds the chunk it came from and the other does not, and no query can tell
/// the difference by reading values out.
#[test]
fn every_implementation_keeps_the_same_rows() {
    for name in ["never", "fixed-threshold", "learned-gain"] {
        let mut narrowed = chunk(2, 100);
        let kept = Selection::from_predicate(100, |row| row % 7 == 0);
        let mut gauge = Gauge::new(4);
        narrow(strategy(name), &mut narrowed, &kept, &mut gauge).expect("the chunk narrows");
        let answered: Vec<Value> =
            (0..narrowed.len()).map(|row| narrowed.value_at(row, 1)).collect();
        let expected: Vec<Value> =
            (0..100i32).filter(|row| row % 7 == 0).map(Value::Integer).collect();
        assert_eq!(answered, expected, "{name} kept different rows");
        assert_eq!(gauge.chunks(), 1);
    }
}

#[test]
fn the_reference_copies_nothing_however_selective_the_filter_was() {
    let never = strategy("never");
    let mut gauge = Gauge::new(16);
    assert!(!never.worth_it(&chunk(1, 1000), &first(1), &mut gauge));
    assert!(!never.worth_it(&chunk(1, 1000), &first(999), &mut gauge));
}

#[test]
fn the_fixed_rule_copies_under_a_fifth_and_not_over_it() {
    let fixed = strategy("fixed-threshold");
    let mut gauge = Gauge::new(1);
    assert!(fixed.worth_it(&chunk(1, 1000), &first(199), &mut gauge));
    assert!(!fixed.worth_it(&chunk(1, 1000), &first(200), &mut gauge));
    assert!(!fixed.worth_it(&chunk(1, 1000), &first(1000), &mut gauge));
}

/// The finding, as a test. The fixed rule answers differently at two selectivities and the same
/// way whatever happens to the rows afterwards, and the gain function is the other way round.
#[test]
fn the_gain_function_reads_the_passes_and_not_the_selectivity() {
    let learned = strategy("learned-gain");
    let mut once = Gauge::new(1);
    let mut often = Gauge::new(32);
    assert!(!learned.worth_it(&chunk(2, 1000), &first(100), &mut once));
    assert!(!learned.worth_it(&chunk(2, 1000), &first(900), &mut once));
    assert!(learned.worth_it(&chunk(2, 1000), &first(100), &mut often));
    assert!(learned.worth_it(&chunk(2, 1000), &first(900), &mut often));
}

/// Twenty rows out of a thousand is where the per column cost of the copy is most of what the
/// copy is, and the gain function is the only one of the three that has that term at all.
#[test]
fn the_gain_function_declines_a_copy_too_small_to_pay_for_its_own_allocation() {
    let learned = strategy("learned-gain");
    let mut gauge = Gauge::new(8);
    assert!(!learned.worth_it(&chunk(8, 1000), &first(2), &mut gauge));
    assert!(learned.worth_it(&chunk(8, 1000), &first(900), &mut gauge));
}

#[test]
fn an_empty_selection_is_copied_so_that_the_chunk_it_came_from_can_go() {
    let learned = strategy("learned-gain");
    let mut gauge = Gauge::new(1);
    assert!(learned.worth_it(&chunk(4, 1000), &Selection::empty(), &mut gauge));
}

#[test]
fn a_slow_copy_moves_the_rate_towards_what_was_measured() {
    let learned = strategy("learned-gain");
    let mut gauge = Gauge::new(4);
    let started = gauge.rate();
    learned.copy_took(&mut gauge, &Copied { rows: 100, bytes: 1000, nanos: 4000 });
    assert!(gauge.rate() > started, "four nanoseconds a byte is slower than the prior");
    let once = gauge.rate();
    learned.copy_took(&mut gauge, &Copied { rows: 100, bytes: 1000, nanos: 4000 });
    assert!(gauge.rate() > once, "a second sample moves it further");
    assert!(gauge.rate() < 4.0, "and it is an average rather than the last sample");
}

#[test]
fn a_copy_of_nothing_teaches_nothing() {
    let learned = strategy("learned-gain");
    let mut gauge = Gauge::new(4);
    let started = gauge.rate();
    learned.copy_took(&mut gauge, &Copied { rows: 0, bytes: 0, nanos: 120 });
    assert_eq!(gauge.rate(), started);
}

/// What a machine that copies slowly does to the decision. The rate is the only thing the
/// implementation learns and it is there to move the line, so a test that never checks that it
/// does is a test of an accumulator rather than of a strategy.
#[test]
fn a_machine_that_copies_slowly_stops_copying() {
    let learned = strategy("learned-gain");
    let mut gauge = Gauge::new(8);
    assert!(learned.worth_it(&chunk(2, 1000), &first(500), &mut gauge));
    for _ in 0..20 {
        learned.copy_took(&mut gauge, &Copied { rows: 500, bytes: 4000, nanos: 40_000 });
    }
    assert!(!learned.worth_it(&chunk(2, 1000), &first(500), &mut gauge));
}

#[test]
fn only_the_one_that_learns_asks_to_be_timed() {
    assert!(!strategy("never").watches());
    assert!(!strategy("fixed-threshold").watches());
    assert!(strategy("learned-gain").watches());
}

#[test]
fn a_compacted_chunk_is_counted_and_a_selected_one_is_not() {
    let mut narrowed = chunk(2, 1000);
    let mut gauge = Gauge::new(1);
    narrow(strategy("fixed-threshold"), &mut narrowed, &first(10), &mut gauge)
        .expect("the chunk narrows");
    assert_eq!((gauge.chunks(), gauge.compactions()), (1, 1));

    let mut narrowed = chunk(2, 1000);
    let mut gauge = Gauge::new(1);
    narrow(strategy("never"), &mut narrowed, &first(10), &mut gauge).expect("the chunk narrows");
    assert_eq!((gauge.chunks(), gauge.compactions()), (1, 0));
}
