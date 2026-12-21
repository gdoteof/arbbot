//! Rule text with holes.
//!
//! A family's template is the rule text of an instance somebody read on both
//! venues, with the parts that change from one instance to the next cut out:
//! `If {name} is #1 on the Netflix Top 10 US Movie on the chart published on
//! {date}, then the market resolves to Yes.` A new instance is the same
//! contract only if its text is that sentence word for word, so [`capture`]
//! either returns what filled the holes or refuses the text.
//!
//! [`capture`]: Template::capture

use arb_core::resolve::{iso_from_day, parse_iso};

#[derive(Debug, Clone, PartialEq)]
enum Part {
    Lit(String),
    Hole(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Template {
    parts: Vec<Part>,
}

/// What filled each hole, in the template's order.
pub type Captures = Vec<(String, String)>;

/// One space for any run of whitespace, and ASCII for the quotes and dashes a
/// venue's editor swaps in. Both the template and the text go through it, so a
/// rewrapped paragraph is not a rule change.
pub fn squash(s: &str) -> String {
    let mapped: String = s
        .chars()
        .map(|c| match c {
            '\u{2018}' | '\u{2019}' => '\'',
            '\u{201c}' | '\u{201d}' => '"',
            '\u{2013}' | '\u{2014}' => '-',
            '\u{a0}' => ' ',
            c => c,
        })
        .collect();
    mapped.split_whitespace().collect::<Vec<_>>().join(" ")
}

impl Template {
    /// `{name}` is a hole; everything else is literal. Two holes may not touch:
    /// nothing would say where one ends.
    pub fn parse(src: &str) -> Result<Template, String> {
        let src = squash(src);
        let mut parts = Vec::new();
        let mut rest = src.as_str();
        while let Some(open) = rest.find('{') {
            let close = rest[open..].find('}').ok_or_else(|| format!("unclosed `{{` in {src:?}"))? + open;
            let name = &rest[open + 1..close];
            if name.is_empty() || !name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit()) {
                return Err(format!("hole `{{{name}}}` in {src:?}: names are lowercase letters and digits"));
            }
            if open > 0 {
                parts.push(Part::Lit(rest[..open].to_string()));
            } else if matches!(parts.last(), Some(Part::Hole(_))) {
                return Err(format!("two holes touch in {src:?}"));
            }
            parts.push(Part::Hole(name.to_string()));
            rest = &rest[close + 1..];
        }
        if !rest.is_empty() {
            parts.push(Part::Lit(rest.to_string()));
        }
        Ok(Template { parts })
    }

    pub fn holes(&self) -> impl Iterator<Item = &str> {
        self.parts.iter().filter_map(|p| match p {
            Part::Hole(h) => Some(h.as_str()),
            Part::Lit(_) => None,
        })
    }

    /// The template with each hole filled by `fill`; `None` if any hole is not.
    pub fn render(&self, fill: impl Fn(&str) -> Option<String>) -> Option<String> {
        let mut out = String::new();
        for p in &self.parts {
            match p {
                Part::Lit(l) => out.push_str(l),
                Part::Hole(h) => out.push_str(&fill(h)?),
            }
        }
        Some(out)
    }

    /// What fills the holes when `text` is this template, and `None` when it is
    /// not — or when it is in more than one way. `A by B by C` against
    /// `{name} by {artist}` has two readings, and choosing one would be
    /// choosing which song the contract is about.
    pub fn capture(&self, text: &str) -> Option<Captures> {
        let text = squash(text);
        let mut found = Vec::new();
        self.walk(0, &text, &mut Vec::new(), &mut found);
        (found.len() == 1).then(|| found.remove(0))
    }

    fn walk(&self, i: usize, rest: &str, got: &mut Captures, found: &mut Vec<Captures>) {
        if found.len() > 1 {
            return;
        }
        match self.parts.get(i) {
            None => {
                if rest.is_empty() {
                    found.push(got.clone());
                }
            }
            Some(Part::Lit(l)) => {
                if let Some(r) = rest.strip_prefix(l.as_str()) {
                    self.walk(i + 1, r, got, found);
                }
            }
            Some(Part::Hole(name)) => match self.parts.get(i + 1) {
                None => {
                    if !rest.is_empty() {
                        got.push((name.clone(), rest.to_string()));
                        found.push(got.clone());
                        got.pop();
                    }
                }
                Some(Part::Lit(next)) => {
                    for (at, _) in rest.match_indices(next.as_str()).filter(|(at, _)| *at > 0) {
                        got.push((name.clone(), rest[..at].to_string()));
                        self.walk(i + 1, &rest[at..], got, found);
                        got.pop();
                    }
                }
                Some(Part::Hole(_)) => {}
            },
        }
    }
}

const MONTHS: [&str; 12] = [
    "january", "february", "march", "april", "may", "june", "july", "august", "september", "october",
    "november", "december",
];

/// `Dec 21, 2026` or `December 21, 2026` as an epoch day.
pub fn parse_date(s: &str) -> Option<i64> {
    let (month_day, year) = s.split_once(", ")?;
    let (month, day) = month_day.split_once(' ')?;
    let month = month.to_ascii_lowercase();
    let m = MONTHS.iter().position(|full| month.len() >= 3 && full.starts_with(&month))? + 1;
    if year.len() != 4 || day.is_empty() || day.len() > 2 || !day.bytes().chain(year.bytes()).all(|b| b.is_ascii_digit()) {
        return None;
    }
    iso_day(&format!("{year}-{m:02}-{:0>2}", day))
}

/// The first and last epoch day of a calendar month.
fn month_span(year: &str, month: usize) -> Option<(i64, i64)> {
    if year.len() != 4 || !year.bytes().all(|b| b.is_ascii_digit()) || !(1..=12).contains(&month) {
        return None;
    }
    let first = iso_day(&format!("{year}-{month:02}-01"))?;
    // No month is longer than 31 days, so day 32 falls in the next one.
    let next = iso_from_day(first + 31);
    Some((first, iso_day(&format!("{}-01", &next[..7]))? - 1))
}

/// `December 2026` or `December, 2026`: the month's first and last epoch day.
pub fn parse_month(s: &str) -> Option<(i64, i64)> {
    let (month, year) = s.split_once(' ')?;
    let month = month.strip_suffix(',').unwrap_or(month).to_ascii_lowercase();
    let m = MONTHS.iter().position(|full| month.len() >= 3 && full.starts_with(&month))? + 1;
    month_span(year, m)
}

/// `12-2026`, as PM-US ends the slug of an event that runs a whole month:
/// that month's last epoch day.
pub fn month_tail(s: &str) -> Option<i64> {
    let (month, year) = s.split_once('-')?;
    if month.len() != 2 || !month.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    month_span(year, month.parse().ok()?).map(|(_, last)| last)
}

/// `2026-12-21` as an epoch day, refusing a date the calendar does not have.
pub fn iso_day(iso: &str) -> Option<i64> {
    if iso.len() != 10 || !iso.is_ascii() {
        return None;
    }
    let day = parse_iso(iso)?;
    (iso_from_day(day) == iso).then_some(day)
}

/// `100,000` as `100000`. A comma that does not set off a group of three
/// digits is not part of a number.
fn ungrouped(whole: &str) -> Option<String> {
    let mut groups = whole.split(',');
    let first = groups.next()?;
    let rest: Vec<&str> = groups.collect();
    (rest.is_empty() || ((1..=3).contains(&first.len()) && rest.iter().all(|g| g.len() == 3)))
        .then(|| std::iter::once(first).chain(rest).collect())
}

/// A strike in ten-thousandths: `3.3400` and `3.34` are both 33400, `14` is
/// 140000, `-0.1` is -1000 and `100,000` is 1000000000. Whole numbers, so two
/// venues' strikes compare exactly.
pub fn parse_strike(s: &str) -> Option<i64> {
    let (negative, s) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s),
    };
    let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
    let whole = ungrouped(whole)?;
    if whole.is_empty() || whole.len() > 9 || frac.len() > 4 || !whole.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
        return None;
    }
    let frac = format!("{frac:0<4}");
    let value = whole.parse::<i64>().ok()? * 10_000 + frac.parse::<i64>().ok()?;
    Some(if negative { -value } else { value })
}

/// A strike as an id writes it: `3p34`, `5p04`, `14`, and `n0p10` for -0.1.
/// At least two decimals when there are any, so `3.3` and `3.30` cannot
/// become two ids.
pub fn strike_key(strike: i64) -> String {
    if strike < 0 {
        return format!("n{}", strike_key(-strike));
    }
    let (whole, frac) = (strike / 10_000, strike % 10_000);
    if frac == 0 {
        return whole.to_string();
    }
    let digits = format!("{frac:04}");
    let digits = digits.trim_end_matches('0');
    format!("{whole}p{digits:0<2}")
}

/// The unaccented letter for the accented Latin ones, and `c` otherwise.
fn unaccent(c: char) -> char {
    match c {
        '\u{e0}'..='\u{e5}' => 'a',
        '\u{c0}'..='\u{c5}' => 'A',
        '\u{e7}' => 'c',
        '\u{c7}' => 'C',
        '\u{e8}'..='\u{eb}' => 'e',
        '\u{c8}'..='\u{cb}' => 'E',
        '\u{ec}'..='\u{ef}' => 'i',
        '\u{cc}'..='\u{cf}' => 'I',
        '\u{f1}' => 'n',
        '\u{d1}' => 'N',
        '\u{f2}'..='\u{f6}' => 'o',
        '\u{d2}'..='\u{d6}' => 'O',
        '\u{f9}'..='\u{fc}' => 'u',
        '\u{d9}'..='\u{dc}' => 'U',
        '\u{fd}' | '\u{ff}' => 'y',
        '\u{dd}' => 'Y',
        c => c,
    }
}

/// A name as an id writes it and as two venues' spellings are compared:
/// lowercase letters and digits only, accents folded.
pub fn slug(name: &str) -> String {
    name.chars().map(unaccent).filter(char::is_ascii_alphanumeric).map(|c| c.to_ascii_lowercase()).collect()
}

/// Rule text as the registry quotes it: squashed, and ASCII only.
pub fn ascii_text(s: &str) -> String {
    squash(s).chars().map(unaccent).filter(char::is_ascii).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caps(t: &str, text: &str) -> Option<Vec<(String, String)>> {
        Template::parse(t).unwrap().capture(text)
    }

    fn pairs(v: &[(&str, &str)]) -> Option<Vec<(String, String)>> {
        Some(v.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect())
    }

    #[test]
    fn a_text_fills_the_holes_or_is_refused() {
        let t = "If average regular gas prices for United States are strictly greater than ${strike} on {date} according to AAA, then the market resolves to Yes.";
        assert_eq!(
            caps(t, "If average regular gas prices for United States are strictly greater than $3.3400 on Dec 28, 2026 according to AAA, then the market resolves to Yes."),
            pairs(&[("strike", "3.3400"), ("date", "Dec 28, 2026")])
        );
        // One changed word is another contract.
        assert_eq!(caps(t, "If average regular gas prices for United States are greater than or equal to $3.3400 on Dec 28, 2026 according to AAA, then the market resolves to Yes."), None);
        // So is anything added after the end, and an empty hole.
        assert_eq!(caps(t, "If average regular gas prices for United States are strictly greater than $3.3400 on Dec 28, 2026 according to AAA, then the market resolves to Yes. Unless it rains."), None);
        assert_eq!(caps("a {x} b", "a  b"), None);
        // A date holds a comma and the literal after it starts with one.
        assert_eq!(
            caps("above {strike} from {date0} to {date}, then the market resolves to Yes.", "above 13 from Dec 21, 2026 to Dec 27, 2026, then the market resolves to Yes."),
            pairs(&[("strike", "13"), ("date0", "Dec 21, 2026"), ("date", "Dec 27, 2026")])
        );
    }

    #[test]
    fn whitespace_and_typographic_quotes_are_not_a_rule_change() {
        let t = "if {name} is #1 on the Billboard Hot 100 chart for the Week of {date}. Outcome sourced from Billboard. Billboard typically updates";
        let text = "if It\u{2019}s  Time is #1 on the Billboard Hot 100  chart for the Week of Jan 2, 2027. Outcome sourced from Billboard.\n\nBillboard typically updates";
        assert_eq!(caps(t, text), pairs(&[("name", "It's Time"), ("date", "Jan 2, 2027")]));
    }

    #[test]
    fn a_text_that_reads_two_ways_is_refused() {
        let t = "if {name} by {artist} is the #1 song";
        assert_eq!(caps(t, "if Last Christmas by Wham! is the #1 song"), pairs(&[("name", "Last Christmas"), ("artist", "Wham!")]));
        assert_eq!(caps(t, "if Stand by Me by Ben E. King is the #1 song"), None);
    }

    #[test]
    fn a_template_is_checked_when_it_is_read() {
        assert!(Template::parse("a {x}{y} b").is_err());
        assert!(Template::parse("a {x b").is_err());
        assert!(Template::parse("a {X} b").is_err());
        assert!(Template::parse("").unwrap().capture("").is_some());
        assert_eq!(Template::parse("{a} and {b}").unwrap().holes().collect::<Vec<_>>(), ["a", "b"]);
    }

    #[test]
    fn dates_strikes_and_names_parse_exactly() {
        let day = parse_iso("2026-12-21").unwrap();
        assert_eq!(parse_date("Dec 21, 2026"), Some(day));
        assert_eq!(parse_date("December 21, 2026"), Some(day));
        assert_eq!(parse_date("Jan 2, 2027"), parse_iso("2027-01-02"));
        assert_eq!(parse_date("Sept 5, 2027"), parse_iso("2027-09-05"));
        for bad in ["Dec 21 2026", "De 21, 2026", "Feb 30, 2027", "Dec 121, 2026", "Dec 21, 26", "21 Dec, 2026", "Ma 1, 2027"] {
            assert_eq!(parse_date(bad), None, "{bad}");
        }
        assert_eq!(iso_day("2026-12-21"), Some(day));
        assert_eq!(iso_day("2026-02-30"), None);
        assert_eq!(iso_day("12-22-2026"), None);
        assert_eq!(iso_day("2026-12-\u{e9}"), None);

        assert_eq!(parse_strike("3.3400"), Some(33_400));
        assert_eq!(parse_strike("3.34"), Some(33_400));
        assert_eq!(parse_strike("14"), Some(140_000));
        assert_eq!(parse_strike("-0.1"), Some(-1_000));
        assert_eq!(parse_strike("100,000"), Some(1_000_000_000));
        assert_eq!(parse_strike("-25,000"), Some(-250_000_000));
        assert_eq!(parse_strike("1,250,000.5"), Some(12_500_005_000));
        for bad in ["", "3.34000", "3,34", "-", "--1", ".5", "1e3", "3.3 ", "1,00", "1000,000", ",100", "100,", "1,0000"] {
            assert_eq!(parse_strike(bad), None, "{bad:?}");
        }
        assert_eq!(strike_key(33_400), "3p34");
        assert_eq!(strike_key(50_400), "5p04");
        assert_eq!(strike_key(33_000), "3p30");
        assert_eq!(strike_key(33_450), "3p345");
        assert_eq!(strike_key(140_000), "14");
        assert_eq!(strike_key(-1_000), "n0p10");
        assert_eq!(strike_key(-250_000_000), "n25000");
        assert_eq!(strike_key(0), "0");

        let dec = (parse_iso("2026-12-01").unwrap(), day + 10);
        assert_eq!(parse_month("December 2026"), Some(dec));
        assert_eq!(parse_month("December, 2026"), Some(dec));
        assert_eq!(parse_month("Dec 2026"), Some(dec));
        assert_eq!(parse_month("February 2028").map(|(a, b)| b - a), Some(28), "a leap year");
        assert_eq!(parse_month("February 2027").map(|(a, b)| b - a), Some(27));
        for bad in ["December", "December 26", "Decembre 2026", "De 2026", "12 2026", "December  2026", "December 2026 "] {
            assert_eq!(parse_month(bad), None, "{bad:?}");
        }
        assert_eq!(month_tail("12-2026"), Some(day + 10));
        assert_eq!(month_tail("02-2027"), parse_iso("2027-02-28"));
        for bad in ["13-2026", "00-2026", "2-2027", "12-26", "2026-12", "12/2026"] {
            assert_eq!(month_tail(bad), None, "{bad:?}");
        }

        assert_eq!(slug("The Murder of JonBen\u{e9}t Ramsey: Limited Series"), "themurderofjonbenetramseylimitedseries");
        assert_eq!(slug("Dr. Seuss' The Grinch"), "drseussthegrinch");
        assert_eq!(slug("xAI"), "xai");
        assert_eq!(ascii_text("The Murder of JonBen\u{e9}t  Ramsey\u{2014}Limited"), "The Murder of JonBenet Ramsey-Limited");
        let t = Template::parse("{film}-ge{strike}").unwrap();
        assert_eq!(t.render(|h| Some(h.to_uppercase())), Some("FILM-geSTRIKE".into()));
        assert_eq!(t.render(|h| (h == "film").then(|| "x".into())), None);
    }
}
