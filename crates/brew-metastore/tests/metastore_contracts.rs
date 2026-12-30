//! Contract tests for `brew-metastore` relocated types (`LeaseGeneration` and `CommitNumberExt`).

use brew_common::CommitNumber;
use brew_metastore::{CommitNumberExt, LeaseGeneration};

#[test]
fn lease_generation_and_commit_number_20_digit_formatting() {
    let g0 = LeaseGeneration::ZERO;
    assert_eq!(g0.get(), 0);
    assert_eq!(g0.next_checked(), Some(LeaseGeneration::new(1)));
    assert_eq!(g0.checked_sub(1), None);
    assert_eq!(LeaseGeneration::MAX.next_checked(), None);
    assert_eq!(
        "12".parse::<LeaseGeneration>().unwrap(),
        LeaseGeneration::new(12)
    );
    assert!("-1".parse::<LeaseGeneration>().is_err());

    assert_eq!(
        CommitNumber::ZERO.format_20_digits(),
        "00000000000000000000"
    );
    assert_eq!(
        CommitNumber::new(41).format_20_digits(),
        "00000000000000000041"
    );
    assert_eq!(CommitNumber::MAX.format_20_digits(), "18446744073709551615");
}
