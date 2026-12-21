//! What the roller (`arb-roll`) and the engines must agree on.
//!
//! A recurring family lists a new instance every week: this week's gas price,
//! this week's Netflix chart. `arb-roll` onboards each one from a template in
//! `config/rollers.yaml`, and nothing in this workspace is rebuilt for it. That
//! works only because an instance's id says when it resolves:
//!
//! ```text
//! xvus-<stem>-<yymmmdd>-<key>        xvus-gasw-26dec28-gt3p34
//! ```
//!
//! The token is the day the instance RESOLVES, which is not always the date
//! the venues print in its ticker: a Billboard chart dated Saturday comes out
//! the Tuesday before. `arb-roll` works the day out from both venues' rule
//! text and writes it into the id; [`crate::resolve::resolve_date`] reads it
//! back here.

/// The stems `arb-roll` may write. A family in `config/rollers.yaml` whose
/// stem is missing here has no resolve date, and `arb-roll` refuses it.
pub const STEMS: &[&str] =
    &["bbw", "bestaiwk", "cpim", "dsld", "dslm", "dslw", "gasd", "gasm", "gasw", "hormuz", "nflx", "nfpm", "njgasw", "rt", "u3m", "ustm"];

const MONTHS: [&str; 12] =
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];

/// `26dec28` for an epoch day.
pub fn date_token(day: i64) -> String {
    let iso = crate::resolve::iso_from_day(day);
    let month: usize = iso[5..7].parse().unwrap_or(1);
    format!("{}{}{}", &iso[2..4], MONTHS[month - 1], &iso[8..10])
}

/// The epoch day a token names; `None` for anything that is not a real date.
pub fn parse_date_token(token: &str) -> Option<i64> {
    let b = token.as_bytes();
    if b.len() != 7 || !b[..2].iter().chain(&b[5..]).all(u8::is_ascii_digit) {
        return None;
    }
    let month = MONTHS.iter().position(|m| m.as_bytes() == &b[2..5])? + 1;
    let iso = format!("20{}-{month:02}-{}", &token[..2], &token[5..]);
    let day = crate::resolve::parse_iso(&iso)?;
    // `parse_iso` takes any day up to 31; February 30 must not become March 2.
    (crate::resolve::iso_from_day(day) == iso).then_some(day)
}

/// The id of one rolled pair.
pub fn rel_id(stem: &str, resolves: i64, key: &str) -> String {
    format!("xvus-{stem}-{}-{key}", date_token(resolves))
}

/// `(stem, resolve day)` when `rel_id` is a rolled pair's id.
pub fn instance(rel_id: &str) -> Option<(&'static str, i64)> {
    let rest = rel_id.strip_prefix("xvus-")?;
    let stem = STEMS.iter().find(|s| rest.strip_prefix(**s).is_some_and(|r| r.starts_with('-')))?;
    let token = rest[stem.len() + 1..].split('-').next()?;
    Some((stem, parse_date_token(token)?))
}

/// Where `arb-roll` keeps the blackout rows of the instances it added: beside
/// the hand-written file, as `<name>.roll.yaml` for `<name>.yaml`. It rewrites
/// that file whole on every run, so a machine never edits the tracked one. The
/// trader reads both.
pub fn blackouts_path(hand_written: &str) -> String {
    match hand_written.strip_suffix(".yaml") {
        Some(stem) => format!("{stem}.roll.yaml"),
        None => format!("{hand_written}.roll"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resolve::parse_iso;

    #[test]
    fn a_token_round_trips_and_a_date_that_does_not_exist_is_refused() {
        let day = parse_iso("2026-12-28").unwrap();
        assert_eq!(date_token(day), "26dec28");
        assert_eq!(parse_date_token("26dec28"), Some(day));
        assert_eq!(parse_date_token("27jan05"), parse_iso("2027-01-05"));
        for bad in ["27feb30", "26dec32", "26dec00", "26xyz28", "2026dec", "+6dec28", "26DEC28", "26dec2", ""] {
            assert_eq!(parse_date_token(bad), None, "{bad}");
        }
    }

    #[test]
    fn an_id_names_its_stem_and_its_day() {
        let day = parse_iso("2026-12-28").unwrap();
        assert_eq!(rel_id("gasw", day, "gt3p34"), "xvus-gasw-26dec28-gt3p34");
        assert_eq!(instance("xvus-gasw-26dec28-gt3p34"), Some(("gasw", day)));
        assert_eq!(instance("xvus-rt-26dec28-angbir-ge46"), Some(("rt", day)));
        // `gasw` is not `njgasw`, and a stem needs its dash.
        assert_eq!(instance("xvus-njgasw-26dec28-gt3p32"), Some(("njgasw", day)));
        assert_eq!(instance("xvus-gaswx-26dec28-gt3p34"), None);
        // The token must come straight after the stem.
        assert_eq!(instance("xvus-rt-avedoo-26dec21-ge40"), None);
        assert_eq!(instance("xvus-hormuz-wk-26dec28"), None);
        assert_eq!(instance("xvus-fedmtg-27jun-nochng"), None);
        // A monthly instance is not the hand-made pair of the same month.
        assert_eq!(instance("xvus-cpim-27jan13-mom-gtn0p10"), Some(("cpim", parse_iso("2027-01-13").unwrap())));
        assert_eq!(instance("xvus-cpi-26dec-mom-gtn0p1"), None);
        assert_eq!(instance("xvus-ust-26dec-10y-hi-gte5p15"), None);
    }

    #[test]
    fn every_stem_is_unambiguous() {
        for (i, a) in STEMS.iter().enumerate() {
            for b in &STEMS[i + 1..] {
                assert!(!a.starts_with(&format!("{b}-")) && !b.starts_with(&format!("{a}-")), "{a} / {b}");
            }
        }
        let mut sorted = STEMS.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted, STEMS, "sorted, no duplicates");
    }

    #[test]
    fn the_rollers_blackout_file_sits_beside_the_hand_written_one() {
        assert_eq!(blackouts_path("config/exit-blackouts.yaml"), "config/exit-blackouts.roll.yaml");
        assert_eq!(blackouts_path("/tmp/b"), "/tmp/b.roll");
    }
}
