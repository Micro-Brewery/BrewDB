#[test]
fn the_runnable_count_is_read_off_the_fourth_field_of_loadavg() {
    assert_eq!(super::runnable("34.03 31.59 29.48 36/708 2154999\n"), Some(36));
    assert_eq!(super::runnable("0.00 0.01 0.05 1/120 77"), Some(1));
    assert_eq!(super::runnable("0.00 0.01 0.05"), None);
    assert_eq!(super::runnable(""), None);
}

#[test]
fn a_shared_machine_lends_the_cores_a_thread_on_each_would_get_and_never_none() {
    assert_eq!(super::shared(6, 0), 6);
    assert_eq!(super::shared(6, 5), 3);
    assert_eq!(super::shared(6, 27), 1);
    assert_eq!(super::shared(16, 4), 12);
    assert_eq!(super::shared(1, 4), 1);
    assert_eq!(super::shared(0, 0), 1);
}
