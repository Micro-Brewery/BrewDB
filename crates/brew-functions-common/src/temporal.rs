//! Shared calendar units and finite timestamp bounds.
pub const MICROS_PER_DAY: i64 = 86_400 * 1_000_000;
pub const MICROS_PER_HOUR: i64 = 3_600 * 1_000_000;
pub const MICROS_PER_MINUTE: i64 = 60 * 1_000_000;
pub const MICROS_PER_SECOND: i64 = 1_000_000;
pub const OLDEST_TIMESTAMP: i64 = -9_223_372_022_400_000_000;
pub const NEWEST_TIMESTAMP: i64 = i64::MAX - 1;
pub fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        _ => 28,
    }
}
