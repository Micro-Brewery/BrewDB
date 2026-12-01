//! Calendar binding for the shared sequence generator.
pub use brew_functions_common::series::{MAX_SERIES, Stepping};
pub fn moment_steps(
    inclusive: bool,
    start: i64,
    end: i64,
    interval: (i32, i32, i64),
) -> brew_common::Result<Stepping> {
    brew_functions_common::series::moment_steps(
        inclusive,
        start,
        end,
        interval,
        crate::datetime::shifted_stamp,
    )
}
