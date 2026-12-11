//! UTC civil-date arithmetic from unix seconds (Hinnant's `civil_from_days`).
//!
//! No `chrono` dependency: the backend only ever needs the UTC calendar date
//! of a flush instant, plus the clock injection point used by tests.

use std::time::{SystemTime, UNIX_EPOCH};

/// Time source for segment rolling. Injected so tests can move the flush clock
/// forward by a day (or any amount) without sleeping.
///
/// The clock only ever decides the *date* part of a segment name; it is read at
/// flush time (never at append time), so the segment date is the flush date.
pub trait Clock: Send + Sync {
    /// Current unix time, in seconds.
    fn now_unix(&self) -> u64;
}

/// Wall-clock implementation (the default).
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_unix(&self) -> u64 {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_secs(),
            Err(_) => 0,
        }
    }
}

/// Fixed, manually advanceable clock for tests.
///
/// `now_unix` reads through an `AtomicU64`, so the clock stays `Send + Sync`
/// (required by `SessionStore::open_with_clock`).
#[derive(Debug, Default)]
pub struct TestClock {
    now: std::sync::atomic::AtomicU64,
}

impl TestClock {
    /// A clock pinned at `unix`.
    pub fn new(unix: u64) -> Self {
        TestClock {
            now: std::sync::atomic::AtomicU64::new(unix),
        }
    }

    /// Move the clock forward by `secs` seconds.
    pub fn advance(&self, secs: u64) {
        self.now
            .fetch_add(secs, std::sync::atomic::Ordering::SeqCst);
    }

    /// Move the clock forward by `days` whole days (86_400 s each).
    pub fn advance_days(&self, days: u64) {
        self.advance(days.saturating_mul(86_400));
    }
}

impl Clock for TestClock {
    fn now_unix(&self) -> u64 {
        self.now.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Days since 1970-01-01 for a proleptic-Gregorian civil date (Hinnant).
///
/// Inverse of `civil_from_days`; exposed for round-trip tests.
pub fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400; // [0, 399]
    let m = i64::from(m);
    let d = i64::from(d);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    era * 146_097 + doe - 719_468
}

/// (year, month, day) of a day count since 1970-01-01 (Hinnant).
pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// UTC civil date (year, month, day) of a unix timestamp.
pub fn utc_date(unix_secs: u64) -> (i64, u32, u32) {
    civil_from_days((unix_secs / 86_400) as i64)
}

/// `YYYYMMDD` stamp of a unix timestamp in UTC (the segment date token).
pub fn utc_date_stamp(unix_secs: u64) -> String {
    let (y, m, d) = utc_date(unix_secs);
    format!("{y:04}{m:02}{d:02}")
}

/// Whether `stamp` is exactly 8 ASCII digits (a well-formed `YYYYMMDD`).
pub fn is_date_stamp(stamp: &str) -> bool {
    stamp.len() == 8 && stamp.bytes().all(|b| b.is_ascii_digit())
}

/// Civil date of a `YYYYMMDD` stamp as `(y, m, d)`; `None` if malformed or not a
/// real calendar date.
pub fn parse_date_stamp(stamp: &str) -> Option<(i64, u32, u32)> {
    if !is_date_stamp(stamp) {
        return None;
    }
    let y: i64 = stamp[0..4].parse().ok()?;
    let m: u32 = stamp[4..6].parse().ok()?;
    let d: u32 = stamp[6..8].parse().ok()?;
    if !(1..=12).contains(&m) || d == 0 {
        return None;
    }
    // Round-trip through the day count to reject 20230230 etc.
    match civil_from_days(days_from_civil(y, m, d)) {
        (yy, mm, dd) if (yy, mm, dd) == (y, m, d) => Some((y, m, d)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_epochs() {
        assert_eq!(utc_date(0), (1970, 1, 1));
        assert_eq!(utc_date_stamp(0), "19700101");
        // 2000-02-29T12:00:00Z (leap day in a leap century).
        assert_eq!(utc_date_stamp(951_825_600), "20000229");
        // 2023-12-31T23:59:59Z
        assert_eq!(utc_date_stamp(1_704_067_199), "20231231");
        // 2024-01-01T00:00:00Z
        assert_eq!(utc_date_stamp(1_704_067_200), "20240101");
        // 2100-03-01T00:00:00Z (2100 is NOT a leap year).
        assert_eq!(utc_date_stamp(4_107_542_400), "21000301");
    }

    #[test]
    fn hinnant_round_trip() {
        // A wide spread of dates (unix time is unsigned, so >= 1970 only).
        for days in (0i64..40_000).step_by(7) {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days, "{y}-{m}-{d}");
            let unix = (days.max(0) * 86_400) as u64;
            assert_eq!(utc_date(unix), (y, m, d));
        }
    }

    #[test]
    fn stamp_parsing() {
        assert_eq!(parse_date_stamp("20240229"), Some((2024, 2, 29)));
        assert_eq!(parse_date_stamp("20230229"), None);
        assert_eq!(parse_date_stamp("20241301"), None);
        assert_eq!(parse_date_stamp("2024131"), None);
    }

    #[test]
    fn test_clock_advances() {
        let clock = TestClock::new(1_700_000_000);
        let before = Clock::now_unix(&clock);
        clock.advance_days(2);
        assert_eq!(Clock::now_unix(&clock), before + 2 * 86_400);
    }
}
