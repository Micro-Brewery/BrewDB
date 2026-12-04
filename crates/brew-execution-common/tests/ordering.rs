use super::{Ordering, WINDOW, Window};
use brew_functions::common::Connective;

impl Ordering {
    /// The order the operands are run in.
    ///
    /// For the tests that say the learning happened, since nothing in the engine asks a connective
    /// what order it settled on. It runs the operands itself.
    pub(crate) fn order(&self) -> &[usize] {
        &self.order
    }
}

/// An ordering over `costs`, with no history yet.
fn ordering(op: Connective, costs: &[f64]) -> Ordering {
    Ordering::new(op, costs.to_vec())
}

/// One chunk of a thousand rows through every operand, each keeping the rows it is told to.
fn chunk(ordering: &mut Ordering, kept: &[usize]) {
    for (operand, &rows) in kept.iter().enumerate() {
        ordering.observed(operand, 1000, rows);
    }
    ordering.relearn();
}

#[test]
fn a_connective_that_has_seen_nothing_runs_its_operands_in_the_order_it_was_given() {
    let mut ordering = ordering(Connective::And, &[1.0, 1.0, 1.0]);
    assert_eq!(ordering.order(), &[0, 1, 2]);
    ordering.relearn();
    assert_eq!(ordering.order(), &[0, 1, 2], "nothing observed is nothing to go on");
}

#[test]
fn the_conjunct_that_rejects_the_most_for_the_least_goes_first() {
    let mut ordering = ordering(Connective::And, &[1.0, 1.0, 1.0]);
    // The middle one keeps a tenth of what it sees and the other two keep nearly everything.
    chunk(&mut ordering, &[900, 100, 800]);
    assert_eq!(ordering.order(), &[1, 2, 0]);
}

#[test]
fn a_cheap_conjunct_beats_an_expensive_one_that_rejects_a_little_more() {
    // A string function against an integer comparison, which is the pair this exists for. The
    // function rejects more rows and still goes second, because it costs twenty times as much.
    let mut ordering = ordering(Connective::And, &[20.0, 1.0]);
    chunk(&mut ordering, &[100, 200]);
    assert_eq!(ordering.order(), &[1, 0]);
    // And it does go first once the comparison stops rejecting anything.
    chunk(&mut ordering, &[100, 1000]);
    for _ in 0..WINDOW {
        chunk(&mut ordering, &[100, 1000]);
    }
    assert_eq!(ordering.order(), &[0, 1]);
}

#[test]
fn an_or_runs_the_branch_that_accepts_the_most_first() {
    // The opposite of the `AND` rule, because a row a branch accepts is one the branches after
    // it never see. The first branch here accepts a tenth and the second nine tenths.
    let mut ordering = ordering(Connective::Or, &[1.0, 1.0]);
    chunk(&mut ordering, &[100, 900]);
    assert_eq!(ordering.order(), &[1, 0]);
}

#[test]
fn an_operand_that_has_not_run_goes_in_front_of_every_operand_that_has() {
    let mut ordering = ordering(Connective::And, &[1.0, 1.0]);
    // The second conjunct never ran, which is what an early break does to the conjunct behind
    // it. Leaving it where it is would keep it there for the rest of the scan.
    ordering.observed(0, 1000, 10);
    ordering.relearn();
    assert_eq!(ordering.order(), &[1, 0]);
}

#[test]
fn a_conjunct_that_costs_nothing_goes_first_whatever_it_rejects() {
    // A bare column reference, read in place out of the chunk. There is no cheaper way to
    // reject a row than one that costs nothing to ask.
    let mut ordering = ordering(Connective::And, &[0.0, 1.0]);
    chunk(&mut ordering, &[990, 10]);
    assert_eq!(ordering.order(), &[0, 1]);
}

#[test]
fn what_the_window_holds_is_the_recent_past_and_not_the_whole_scan() {
    // The shape a clustered column produces: a conjunct rejects everything for a while and then
    // rejects nothing. A whole scan average would still be reordering the predicate around the
    // first half a long time after the data stopped looking like that.
    let mut ordering = ordering(Connective::And, &[1.0, 1.0]);
    for _ in 0..WINDOW {
        chunk(&mut ordering, &[0, 1000]);
    }
    assert_eq!(ordering.order(), &[0, 1]);
    for _ in 0..WINDOW {
        chunk(&mut ordering, &[1000, 0]);
    }
    assert_eq!(ordering.order(), &[1, 0], "the first half is out of the window by now");
}

#[test]
fn a_chunk_that_reached_an_operand_with_no_rows_is_not_an_observation() {
    let mut ordering = ordering(Connective::And, &[1.0, 1.0]);
    // The first conjunct rejected every row, so the second was handed an empty selection. That
    // is a chunk the second one told us nothing about and it still ranks as untrained.
    ordering.observed(0, 1000, 0);
    ordering.observed(1, 0, 0);
    ordering.relearn();
    assert_eq!(ordering.order(), &[1, 0], "an operand given nothing has still not run");
}

#[test]
fn the_totals_a_window_carries_are_what_a_walk_over_it_would_say() {
    let mut window = Window::default();
    for at in 0..WINDOW * 2 {
        window.record(100, at % 10);
    }
    let walked: u64 = window.ring.iter().map(|&(_, kept)| u64::from(kept)).sum();
    assert_eq!(window.kept, walked);
    assert_eq!(window.given, 100 * WINDOW as u64);
}
