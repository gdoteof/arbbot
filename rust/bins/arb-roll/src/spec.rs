//! `config/rollers.yaml`: one entry per recurring family.
//!
//! An entry is the result of somebody reading both venues' rules for one
//! instance and finding them the same contract. It records that text with the
//! instance-specific parts cut out, and what is known about the family's
//! timing. Everything `arb-roll` adds comes from an entry here.

use serde::Deserialize;

use crate::template::{parse_strike, Template};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Doc {
    families: Vec<Raw>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Raw {
    stem: String,
    key: String,
    kalshi: RawKalshi,
    pmus: RawPmus,
    #[serde(default)]
    pmus_strike_minus_kalshi: i64,
    #[serde(default)]
    strike_unit: Option<String>,
    #[serde(default)]
    weekdays_only: bool,
    #[serde(default)]
    resolves_days_after_date: i64,
    entries_stop: String,
    why: String,
    #[serde(default)]
    windows: Vec<WindowSpec>,
    confidence: String,
    oracle_risk: String,
    #[serde(default)]
    category: Option<String>,
    read_on: String,
    caveats: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawKalshi {
    series: String,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    subtitle: Option<String>,
    rules: String,
    #[serde(default)]
    rules_secondary: Option<Texts>,
    #[serde(default)]
    other_rules: Vec<String>,
}

/// One text, or each wording somebody has read and found to be the same rule.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Texts {
    One(String),
    Any(Vec<String>),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPmus {
    tag: String,
    event_prefix: String,
    #[serde(default)]
    event_date: Option<String>,
    #[serde(default)]
    film: bool,
    rules: Vec<String>,
}

/// A reveal before the last one, which moves the family without deciding it:
/// last week's chart, the previous PortWatch release. Entries stop for `hours`
/// from 00:00 Eastern, `days_before_resolve` days ahead of the resolve date.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WindowSpec {
    pub days_before_resolve: i64,
    pub hours: i64,
    pub why: String,
}

/// When entries stop for good.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Stop {
    /// 00:00 Eastern on the day Kalshi stops trading.
    Midnight,
    /// This many hours before Kalshi stops trading.
    HoursBeforeClose(i64),
}

#[derive(Debug)]
pub struct Family {
    pub stem: String,
    /// What follows the date token in an id: `gt{strike}`, `movus-{name}`.
    pub key: Template,
    pub series: String,
    /// A URL the Kalshi event must name as its settlement source, for a rule
    /// text that does not say where its figure comes from.
    pub k_source: Option<String>,
    pub k_rules: Template,
    /// Kalshi's display subtitle as a template, where it carries something the
    /// rule text leaves out (`:: {artist}`).
    pub k_subtitle: Option<Template>,
    /// Each wording of Kalshi's secondary rules the family has been read
    /// with; a market must carry one of them.
    pub k_secondary: Vec<Template>,
    /// The rule text of another product Kalshi lists under the same series
    /// (the quarter's Treasury range beside the month's). A market that reads
    /// as one of these is not this family's, and is not a reworded rule.
    pub k_other: Vec<Template>,
    pub tag: String,
    /// What a PM-US event slug of this family is, up to its date. A hole
    /// stands for one word of the slug: the film code (`{film}`, which a
    /// family with `film: true` has between its prefix and the date), or the
    /// month's name in `uscpi-{mon}-mom-`.
    pub event: Template,
    /// The slug ends in `12-2026`, not in a day: the event runs to the end of
    /// that month.
    pub event_month: bool,
    pub p_rules: Vec<Template>,
    /// PM-US's rules name the day the figure comes out (`{release}`), which is
    /// the date in its event slug: the pair resolves that day.
    pub by_release: bool,
    /// PM-US asks "N or more" where Kalshi asks "above N-1": 1. In units of
    /// `strike_unit`.
    pub strike_offset: i64,
    /// The step the figure is published in, in ten-thousandths: "above 5.14"
    /// is "5.15 or more" only for a figure published to two decimals.
    pub strike_unit: i64,
    /// The figure comes out on weekdays only, so a period that stops on a
    /// Friday is the period that stops on the Sunday after it.
    pub weekdays_only: bool,
    pub resolves_after: i64,
    pub stop: Stop,
    pub why: String,
    pub windows: Vec<WindowSpec>,
    pub confidence: String,
    pub oracle_risk: String,
    pub category: Option<String>,
    pub read_on: String,
    pub caveats: Vec<String>,
}

impl Family {
    /// `KXAAAGASW`: how a report names the family.
    pub fn label(&self) -> &str {
        &self.series
    }
}

fn has(t: &Template, hole: &str) -> bool {
    t.holes().any(|h| h == hole)
}

fn ascii(what: &str, s: &str) -> Result<(), String> {
    if s.is_ascii() && !s.trim().is_empty() {
        Ok(())
    } else {
        Err(format!("{what} must be non-empty ASCII, got {s:?}"))
    }
}

fn compile(r: Raw) -> Result<Family, String> {
    let at = |e: String| format!("{} ({}): {e}", r.stem, r.kalshi.series);
    if !arb_core::roll::STEMS.contains(&r.stem.as_str()) {
        return Err(at(format!("stem `{}` is not in arb_core::roll::STEMS, so its ids would have no resolve date", r.stem)));
    }
    let key = Template::parse(&r.key).map_err(&at)?;
    let k_rules = Template::parse(&r.kalshi.rules).map_err(&at)?;
    let k_secondary = match r.kalshi.rules_secondary {
        None => vec![String::new()],
        Some(Texts::One(t)) => vec![t],
        Some(Texts::Any(ts)) => ts,
    };
    let k_secondary = k_secondary.iter().map(|t| Template::parse(t)).collect::<Result<Vec<_>, _>>().map_err(&at)?;
    if k_secondary.is_empty() {
        return Err(at("kalshi.rules_secondary is an empty list: leave it out when Kalshi writes none".into()));
    }
    let k_subtitle = r.kalshi.subtitle.as_deref().map(Template::parse).transpose().map_err(&at)?;
    let p_rules = r.pmus.rules.iter().map(|t| Template::parse(t)).collect::<Result<Vec<_>, _>>().map_err(&at)?;
    if p_rules.is_empty() {
        return Err(at("pmus.rules is empty".into()));
    }
    if !has(&k_rules, "date") && !has(&k_rules, "month") {
        return Err(at("kalshi.rules has neither {date} nor {month}".into()));
    }
    if !has(&k_rules, "strike") && !has(&k_rules, "name") {
        return Err(at("kalshi.rules has neither {strike} nor {name}: nothing tells two markets apart".into()));
    }
    // Both venues must say the same things about a market, or a pair could
    // agree on a strike and differ on the period.
    // A `{month}` names a period's first day as well as its last.
    let says = |t: &Template, hole: &str| has(t, hole) || (hole == "date0" && has(t, "month"));
    for hole in ["date0", "name", "artist", "strike"] {
        let kalshi = says(&k_rules, hole) || k_subtitle.as_ref().is_some_and(|t| says(t, hole));
        if p_rules.iter().any(|p| says(p, hole) != kalshi) {
            return Err(at(format!("{{{hole}}} is in one venue's rules and not the other's")));
        }
    }
    let by_release = p_rules.iter().any(|p| has(p, "release"));
    if by_release != p_rules.iter().all(|p| has(p, "release")) {
        return Err(at("{release} is in some of pmus.rules and not in others".into()));
    }
    if has(&k_rules, "release") || k_secondary.iter().any(|t| has(t, "release")) {
        return Err(at("{release} is the date in PM-US's event slug; Kalshi's rules cannot fill it".into()));
    }
    if by_release && r.resolves_days_after_date != 0 {
        return Err(at("a family with {release} resolves that day; resolves_days_after_date does not apply".into()));
    }
    let k_other = r.kalshi.other_rules.iter().map(|t| Template::parse(t)).collect::<Result<Vec<_>, _>>().map_err(&at)?;
    let event = if r.pmus.film { format!("{}{{film}}-", r.pmus.event_prefix) } else { r.pmus.event_prefix.clone() };
    let event = Template::parse(&event).map_err(&at)?;
    let event_month = match r.pmus.event_date.as_deref() {
        None | Some("yyyy-mm-dd") => false,
        Some("mm-yyyy") => true,
        Some(other) => return Err(at(format!("pmus.event_date is `yyyy-mm-dd` or `mm-yyyy`, got {other:?}"))),
    };
    let strike_unit = match r.strike_unit.as_deref() {
        None => 10_000,
        Some(u) => parse_strike(u).filter(|u| *u > 0).ok_or_else(|| at(format!("strike_unit is a positive number, got {u:?}")))?,
    };
    for hole in key.holes() {
        let ok = match hole {
            "strike" | "name" => has(&k_rules, hole),
            "film" => r.pmus.film,
            _ => false,
        };
        if !ok {
            return Err(at(format!("key uses {{{hole}}}, which nothing supplies")));
        }
    }
    if r.pmus.film != has(&key, "film") {
        return Err(at("pmus.film and a {film} in the key go together".into()));
    }
    let stop = match r.entries_stop.as_str() {
        "midnight" => Stop::Midnight,
        s => match s.strip_suffix('h').and_then(|h| h.parse::<i64>().ok()) {
            Some(h) if (1..=168).contains(&h) => Stop::HoursBeforeClose(h),
            _ => return Err(at(format!("entries_stop is `midnight` or `<hours>h`, got {s:?}"))),
        },
    };
    if !(-7..=7).contains(&r.resolves_days_after_date) {
        return Err(at("resolves_days_after_date is out of range".into()));
    }
    for w in &r.windows {
        if w.days_before_resolve < 1 || w.hours < 1 {
            return Err(at("a window needs days_before_resolve >= 1 and hours >= 1".into()));
        }
        ascii("a window's why", &w.why).map_err(&at)?;
    }
    ascii("why", &r.why).map_err(&at)?;
    ascii("read_on", &r.read_on).map_err(&at)?;
    for c in &r.caveats {
        ascii("a caveat", c).map_err(&at)?;
    }
    if r.caveats.is_empty() {
        return Err(at("caveats is empty: say what makes the two venues the same contract".into()));
    }
    Ok(Family {
        stem: r.stem,
        key,
        series: r.kalshi.series,
        k_source: r.kalshi.source,
        k_rules,
        k_subtitle,
        k_secondary,
        k_other,
        tag: r.pmus.tag,
        event,
        event_month,
        p_rules,
        by_release,
        strike_offset: r.pmus_strike_minus_kalshi,
        strike_unit,
        weekdays_only: r.weekdays_only,
        resolves_after: r.resolves_days_after_date,
        stop,
        why: r.why,
        windows: r.windows,
        confidence: r.confidence,
        oracle_risk: r.oracle_risk,
        category: r.category,
        read_on: r.read_on,
        caveats: r.caveats,
    })
}

pub fn parse(text: &str) -> Result<Vec<Family>, String> {
    let doc: Doc = serde_yaml::from_str(text).map_err(|e| e.to_string())?;
    let families = doc.families.into_iter().map(compile).collect::<Result<Vec<_>, _>>()?;
    // Two families may share a stem (the four Netflix charts), never a series:
    // each market must have one template to answer to.
    for (i, a) in families.iter().enumerate() {
        if families[i + 1..].iter().any(|b| b.series == a.series) {
            return Err(format!("{} appears twice", a.series));
        }
    }
    Ok(families)
}

pub fn load(path: &str) -> Result<Vec<Family>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
    parse(&text).map_err(|e| format!("{path}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONE: &str = r#"
families:
  - stem: gasw
    key: "gt{strike}"
    kalshi:
      series: KXAAAGASW
      rules: "If gas is strictly greater than ${strike} on {date}, then the market resolves to Yes."
    pmus:
      tag: gas
      event_prefix: usgas-week-
      rules: ["Yes if gas is greater than ${strike} for {date}."]
    entries_stop: midnight
    why: AAA publishes at 10:00 ET
    confidence: "0.95"
    oracle_risk: low
    read_on: "2026-12-19"
    caveats: ["Same AAA figure."]
"#;

    #[test]
    fn a_family_compiles_and_a_broken_one_says_why() {
        let f = &parse(ONE).unwrap()[0];
        assert_eq!((f.stem.as_str(), f.label(), f.stop, f.strike_offset), ("gasw", "KXAAAGASW", Stop::Midnight, 0));
        let broken = |from: &str, to: &str| parse(&ONE.replace(from, to)).unwrap_err();
        assert!(broken("stem: gasw", "stem: gasweekly").contains("STEMS"));
        assert!(broken("on {date}, then", "on the day, then").contains("{date}"));
        assert!(broken("for {date}.\"]", "for {date} from {date0}.\"]").contains("{date0}"));
        assert!(broken("gt{strike}", "gt{name}").contains("{name}"));
        assert!(broken("gas is greater than ${strike} for {date}.", "gas by {artist} is greater than ${strike} for {date}.").contains("{artist}"));
        let with_artist = ONE
            .replace("gas is greater than ${strike} for {date}.", "gas by {artist} is greater than ${strike} for {date}.")
            .replace("      series: KXAAAGASW\n", "      series: KXAAAGASW\n      subtitle: \":: {artist}\"\n");
        assert!(parse(&with_artist).unwrap()[0].k_subtitle.is_some());
        assert!(broken("entries_stop: midnight", "entries_stop: noon").contains("entries_stop"));
        assert!(broken("AAA publishes at 10:00 ET", "AAA publie \u{e0} 10 h").contains("ASCII"));
        assert!(broken("oracle_risk: low", "oracle_risk: low\n    budget: 5").contains("budget"));
        assert!(parse(&format!("{ONE}{}", ONE.replace("families:\n", ""))).unwrap_err().contains("twice"));
        assert_eq!(parse(&ONE.replace("midnight", "24h")).unwrap()[0].stop, Stop::HoursBeforeClose(24));
    }

    #[test]
    fn a_monthly_family_compiles_and_a_broken_one_says_why() {
        let month = ONE
            .replace("stem: gasw", "stem: cpim")
            .replace("${strike} on {date}, then", "{strike}% in {month}, then")
            .replace("event_prefix: usgas-week-", "event_prefix: \"uscpi-{mon}-mom-\"")
            .replace("${strike} for {date}.", "{strike}% for {month}, out on {release}.");
        let f = &parse(&month).unwrap()[0];
        assert!(f.by_release && !f.event_month && !f.weekdays_only);
        assert_eq!((f.strike_unit, f.k_secondary.len(), f.k_other.len()), (10_000, 1, 0));
        assert_eq!(f.event.holes().collect::<Vec<_>>(), ["mon"]);
        let broken = |from: &str, to: &str| parse(&month.replace(from, to)).unwrap_err();
        // PM-US's slug carries the release day; Kalshi's text cannot.
        assert!(broken("in {month}, then", "in {month} out on {release}, then").contains("{release}"));
        assert!(broken("entries_stop: midnight", "resolves_days_after_date: 1\n    entries_stop: midnight").contains("resolves that day"));
        // Every wording of PM-US's rule names the release day, or none does.
        assert!(broken("out on {release}.\"]", "out on {release}.\", \"Yes above {strike}% for {month}.\"]").contains("in some of pmus.rules"));
        // A month says when a period starts, so both venues must say it.
        assert!(broken("for {month}, out", "for {date}, out").contains("{date0}"));
        assert!(broken("tag: gas", "tag: gas\n      event_date: yyyy").contains("event_date"));
        assert!(broken("entries_stop: midnight", "strike_unit: \"0\"\n    entries_stop: midnight").contains("strike_unit"));
        assert!(broken("      rules: \"If", "      rules_secondary: []\n      rules: \"If").contains("rules_secondary"));

        let ust = month
            .replace("tag: gas", "tag: gas\n      event_date: mm-yyyy")
            .replace("      rules: \"If", "      rules_secondary: [\"\", \"Closes at 8:29.\"]\n      other_rules: [\"Another product {strike}.\"]\n      rules: \"If")
            .replace("entries_stop: midnight", "strike_unit: \"0.01\"\n    weekdays_only: true\n    pmus_strike_minus_kalshi: -1\n    entries_stop: midnight");
        let f = &parse(&ust).unwrap()[0];
        assert!(f.event_month && f.weekdays_only);
        assert_eq!((f.strike_unit, f.strike_offset, f.k_secondary.len(), f.k_other.len()), (100, -1, 2, 1));
    }

    /// The file this binary ships with: a typo in it stops every family.
    #[test]
    fn the_shipped_file_compiles() {
        let families = parse(include_str!("../../../../config/rollers.yaml")).unwrap();
        assert!(families.len() >= 34, "{}", families.len());
        for f in &families {
            assert!(arb_core::fees::kalshi_series_fee_known(&format!("{}-X", f.series)), "{}: no fee row", f.series);
        }
    }
}
