use brew_pipeline::keep_pages;

#[test]
fn keeping_pages_works_on_glibc_and_is_harmless_everywhere_else() {
    let changed = keep_pages();
    // Calling it twice is what a second database in the same process does, and it has to be
    // safe and has to give the same answer.
    assert_eq!(changed, keep_pages());
    if cfg!(all(target_os = "linux", target_env = "gnu")) {
        assert!(changed, "glibc refused one of the three settings");
    } else {
        assert!(!changed, "something was changed on a target that has no mallopt");
    }
}
