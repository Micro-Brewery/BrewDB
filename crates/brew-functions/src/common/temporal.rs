//! Shared calendar units and finite timestamp bounds.
pub const MICROS_PER_DAY: i64 = 86_400 * 1_000_000;
pub const MICROS_PER_HOUR: i64 = 3_600 * 1_000_000;
pub const MICROS_PER_MINUTE: i64 = 60 * 1_000_000;
pub const MICROS_PER_SECOND: i64 = 1_000_000;
/// The oldest and the newest timestamp, which is not the whole of an `i64` of microseconds.
///
/// The top of the `i64` is `infinity` upstream, so the newest timestamp is the one below it, which
/// is `294247-01-10 04:00:54.775806`. The oldest is the first midnight that fits, which is
/// `290309-12-22 (BC) 00:00:00`, because the day before it does not fit at all and a timestamp is
/// a whole day plus a time inside it.
pub const OLDEST_TIMESTAMP: i64 = -9_223_372_022_400_000_000;
pub const NEWEST_TIMESTAMP: i64 = i64::MAX - 1;
/// How many days that month of that year has.
///
/// A date that names the thirty first of April is out of range upstream and was the first of May
/// here, which is a wrong answer and not only a wrong message.
pub fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        _ => 28,
    }
}
