//! Contract tests for `brew-txn` relocated `ViewLag`.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::time::Duration;

use brew_txn::{DEFAULT_VIEW_LAG, ViewLag};

fn hash_of<T: Hash>(value: &T) -> u64 {
    let mut h = DefaultHasher::new();
    value.hash(&mut h);
    h.finish()
}

#[test]
fn view_lag_canonical_zero_equivalence_and_hash_consistency() {
    assert_eq!(DEFAULT_VIEW_LAG, Duration::from_secs(1));
    assert_eq!(ViewLag::default().as_duration(), DEFAULT_VIEW_LAG);
    assert!(!ViewLag::default().is_linearizable());

    let bounded_zero = ViewLag::bounded(Duration::ZERO);
    let linearizable = ViewLag::linearizable();
    assert_eq!(bounded_zero, linearizable);
    assert_eq!(bounded_zero, ViewLag::LINEARIZABLE);
    assert_eq!(hash_of(&bounded_zero), hash_of(&linearizable));
    assert!(bounded_zero.is_linearizable());
    assert_eq!(bounded_zero.as_duration(), Duration::ZERO);
    assert_eq!(bounded_zero.to_string(), "linearizable");

    let bounded_5s = ViewLag::bounded(Duration::from_secs(5));
    assert!(!bounded_5s.is_linearizable());
    assert_eq!(bounded_5s.as_duration(), Duration::from_secs(5));
    assert!(linearizable < bounded_5s);
}
