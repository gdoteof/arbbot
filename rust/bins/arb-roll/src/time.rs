//! Instants and US Eastern days. Both venues state their deadlines in Eastern
//! time, and every blackout row in this repo is written as a UTC instant.

use arb_core::resolve::{iso_from_day, parse_iso};

const DAY: i64 = 86_400;

/// `2026-12-21T04:59:00Z` (a fraction of a second is allowed and dropped).
pub fn parse_z(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if !s.is_ascii() || b.len() < 20 || b[10] != b'T' || b[13] != b':' || b[16] != b':' || b[b.len() - 1] != b'Z' {
        return None;
    }
    let tail = &s[19..s.len() - 1];
    if !(tail.is_empty() || tail.starts_with('.') && tail[1..].bytes().all(|c| c.is_ascii_digit())) {
        return None;
    }
    let day = crate::template::iso_day(&s[..10])?;
    let num = |r: std::ops::Range<usize>| s.get(r)?.parse::<i64>().ok();
    let (h, m, sec) = (num(11..13)?, num(14..16)?, num(17..19)?);
    (h < 24 && m < 60 && sec < 60).then_some(day * DAY + h * 3600 + m * 60 + sec)
}

pub fn fmt_z(ts: i64) -> String {
    let (day, s) = (ts.div_euclid(DAY), ts.rem_euclid(DAY));
    format!("{}T{:02}:{:02}:{:02}Z", iso_from_day(day), s / 3600, s % 3600 / 60, s % 60)
}

/// The `n`th Sunday (1-based) of `month` in `year`, as an epoch day.
fn nth_sunday(year: i64, month: i64, n: i64) -> i64 {
    let first = parse_iso(&format!("{year:04}-{month:02}-01")).unwrap_or(0);
    // 1970-01-01 was a Thursday, so `(day + 4) % 7` is 0 on a Sunday.
    first + (7 - (first + 4).rem_euclid(7)) % 7 + 7 * (n - 1)
}

/// Seconds to add to UTC for US Eastern time at `ts`: daylight time runs from
/// 02:00 EST on the second Sunday of March to 02:00 EDT on the first Sunday of
/// November.
pub fn et_offset(ts: i64) -> i64 {
    let year: i64 = iso_from_day(ts.div_euclid(DAY))[..4].parse().unwrap_or(1970);
    let starts = nth_sunday(year, 3, 2) * DAY + 7 * 3600;
    let ends = nth_sunday(year, 11, 1) * DAY + 6 * 3600;
    if (starts..ends).contains(&ts) { -4 * 3600 } else { -5 * 3600 }
}

/// The Eastern calendar day `ts` falls on, as an epoch day.
pub fn et_day(ts: i64) -> i64 {
    (ts + et_offset(ts)).div_euclid(DAY)
}

/// 00:00 Eastern on `day`.
pub fn et_midnight(day: i64) -> i64 {
    // The clocks change at 02:00, so whichever offset is in force at the
    // daylight-time candidate is the offset at midnight.
    let daylight = day * DAY + 4 * 3600;
    if et_offset(daylight) == -4 * 3600 { daylight } else { daylight + 3600 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instants_round_trip() {
        let ts = parse_z("2026-12-21T04:59:00Z").unwrap();
        assert_eq!(ts, 1_797_829_140);
        assert_eq!(fmt_z(ts), "2026-12-21T04:59:00Z");
        assert_eq!(parse_z("2026-12-17T03:26:15.74603Z"), parse_z("2026-12-17T03:26:15Z"));
        for bad in ["2026-12-21", "2026-12-21T04:59:00", "2026-12-21 04:59:00Z", "2026-02-30T00:00:00Z", "2026-12-21T24:00:00Z", "2026-12-21T04:59:00+00:00Z", "2026-12-21T04:59:00\u{e9}\u{e9}Z"] {
            assert_eq!(parse_z(bad), None, "{bad}");
        }
    }

    /// The hand-written rows in config/exit-blackouts.yaml are the reference:
    /// 05:00Z in winter, 04:00Z once daylight time starts on 2027-03-14.
    #[test]
    fn eastern_midnight_matches_the_hand_written_rows() {
        let midnight = |iso: &str| fmt_z(et_midnight(parse_iso(iso).unwrap()));
        assert_eq!(midnight("2026-12-20"), "2026-12-20T05:00:00Z");
        assert_eq!(midnight("2027-01-13"), "2027-01-13T05:00:00Z");
        assert_eq!(midnight("2027-03-14"), "2027-03-14T05:00:00Z", "the change is at 02:00, after midnight");
        assert_eq!(midnight("2027-03-15"), "2027-03-15T04:00:00Z");
        assert_eq!(midnight("2027-04-28"), "2027-04-28T04:00:00Z");
        assert_eq!(midnight("2027-11-07"), "2027-11-07T04:00:00Z", "still daylight time at midnight");
        assert_eq!(midnight("2027-11-08"), "2027-11-08T05:00:00Z");
    }

    #[test]
    fn a_close_at_2359_eastern_is_the_day_before_in_utc_terms() {
        // Kalshi's weekly gas market: 04:59Z on the 21st is 23:59 on the 20th.
        assert_eq!(et_day(parse_z("2026-12-21T04:59:00Z").unwrap()), parse_iso("2026-12-20").unwrap());
        assert_eq!(et_day(parse_z("2026-12-21T15:00:00Z").unwrap()), parse_iso("2026-12-21").unwrap());
        assert_eq!(et_day(parse_z("2027-06-09T03:59:00Z").unwrap()), parse_iso("2027-06-08").unwrap());
        assert_eq!(et_offset(parse_z("2027-03-14T06:59:59Z").unwrap()), -5 * 3600);
        assert_eq!(et_offset(parse_z("2027-03-14T07:00:00Z").unwrap()), -4 * 3600);
        assert_eq!(et_offset(parse_z("2027-11-07T05:59:59Z").unwrap()), -4 * 3600);
        assert_eq!(et_offset(parse_z("2027-11-07T06:00:00Z").unwrap()), -5 * 3600);
    }
}
