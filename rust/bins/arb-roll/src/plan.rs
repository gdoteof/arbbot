//! What to add: the families, what both venues list, and what the registry
//! already holds, in; registry entries and the reasons for everything left
//! out, out. Nothing here reads a clock, a file or a socket.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use arb_core::resolve::iso_from_day;
use serde::{Deserialize, Serialize};

use crate::spec::{Family, Stop};
use crate::template::{ascii_text, iso_day, month_tail, parse_date, parse_month, parse_strike, slug, strike_key, Captures};
use crate::time::{et_day, et_midnight, fmt_z};

/// An instance whose entries stop sooner than this is not added: the restart
/// that installs a pair takes minutes, and it would be blacked out on arrival.
pub const MIN_LIFE_S: i64 = 3600;

#[derive(Debug, Clone, PartialEq)]
pub struct KalshiMarket {
    pub ticker: String,
    pub event_ticker: String,
    pub exchange_index: i64,
    /// The URLs its event names as settlement sources.
    pub sources: Vec<String>,
    pub status: String,
    /// Kalshi's display subtitle; `:: <artist>` on the Billboard markets, whose
    /// rule text names the title alone.
    pub subtitle: String,
    pub rules_primary: String,
    pub rules_secondary: String,
    /// When Kalshi stops trading it, epoch seconds.
    pub close_ts: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PmusMarket {
    pub slug: String,
    pub event_slug: String,
    pub description: String,
    pub open: bool,
}

/// What the venues list: Kalshi markets by series, PM-US markets by tag.
#[derive(Debug, Default)]
pub struct Listing {
    pub kalshi: BTreeMap<String, Vec<KalshiMarket>>,
    pub pmus: BTreeMap<String, Vec<PmusMarket>>,
}

/// What the registry already holds.
#[derive(Debug, Default)]
pub struct Held {
    pub ids: BTreeSet<String>,
    /// `(venue, market)` -> the relationship that pairs it.
    pub legs: HashMap<(String, String), String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Leg {
    pub venue: String,
    pub market_id: String,
    pub side: String,
    pub role: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Citations {
    pub kalshi: String,
    pub polymarket_us: String,
}

/// A bounded stretch with no entries, epoch seconds.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RollWindow {
    pub from: i64,
    pub until: i64,
    pub why: String,
}

/// What `arb-roll` knows about a pair it added, kept on the registry entry so
/// the blackout rows can be rebuilt from the registry alone. Instants are
/// epoch seconds: a YAML timestamp does not survive a round trip through
/// every tool that edits the registry.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Roll {
    /// Entries stop here for good.
    pub stop: i64,
    pub why: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub windows: Vec<RollWindow>,
}

/// One registry relationship, in the registry's field order.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Entry {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub legs: Vec<Leg>,
    pub direction: String,
    pub rule_citations: Citations,
    pub verdict: String,
    pub caveats: Vec<String>,
    pub vetted_by: String,
    pub confidence: String,
    pub vetted_at: String,
    pub oracle_risk: String,
    pub tranche: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    pub roll: Roll,
}

#[derive(Debug, Default)]
pub struct Plan {
    pub add: Vec<Entry>,
    /// Somebody has to look: a family's text changed, a market sits on an
    /// exchange shard with no cash, a date does not fit.
    pub flagged: Vec<String>,
    /// Everything else left out, and one line per family on what was found.
    pub notes: Vec<String>,
}

/// What a rule text says about its market.
#[derive(Debug, Default, Clone, PartialEq)]
struct Read {
    date: Option<i64>,
    date0: Option<i64>,
    /// The day the figure comes out, where the text names it.
    release: Option<i64>,
    name: Option<String>,
    artist: Option<String>,
    strike: Option<i64>,
}

fn set<T: PartialEq>(slot: &mut Option<T>, v: T) -> Option<()> {
    match slot {
        Some(old) if *old != v => None,
        _ => {
            *slot = Some(v);
            Some(())
        }
    }
}

/// `None` when a hole does not parse, or when the text names two different
/// dates, strikes or names for the same hole.
fn read(caps: &Captures) -> Option<Read> {
    let mut r = Read::default();
    for (hole, text) in caps {
        match hole.as_str() {
            "date" => set(&mut r.date, parse_date(text)?)?,
            "date0" => set(&mut r.date0, parse_date(text)?)?,
            // A calendar month is the period from its first day to its last.
            "month" => {
                let (first, last) = parse_month(text)?;
                set(&mut r.date0, first)?;
                set(&mut r.date, last)?;
            }
            "release" => set(&mut r.release, parse_date(text)?)?,
            "strike" => set(&mut r.strike, parse_strike(text)?)?,
            "name" => set(&mut r.name, text.clone())?,
            "artist" => set(&mut r.artist, text.clone())?,
            // Anything else a template cuts out is not what tells two markets apart.
            _ => {}
        }
    }
    Some(r)
}

/// What makes two markets the same one. The strike is in PM-US's terms.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    date: i64,
    date0: Option<i64>,
    name: String,
    artist: String,
    strike: Option<i64>,
}

fn weekend(day: i64) -> bool {
    // Epoch day 0 was a Thursday.
    (day + 3).rem_euclid(7) >= 5
}

/// The end of a period moved out over the weekend days beyond it, as far as
/// its month goes: with no figure on a weekend, "Oct 1 to Oct 30" (a Friday)
/// and "October" are one period. `step` is 1 for a last day, -1 for a first.
fn over_weekend(mut day: i64, step: i64) -> i64 {
    let month = |d: i64| iso_from_day(d)[..7].to_string();
    while weekend(day + step) && month(day + step) == month(day) {
        day += step;
    }
    day
}

/// A period's last and first day as both venues of the family would name it.
fn period(f: &Family, date: i64, date0: Option<i64>) -> (i64, Option<i64>) {
    match f.weekdays_only {
        true => (over_weekend(date, 1), date0.map(|d| over_weekend(d, -1))),
        false => (date, date0),
    }
}

/// `shift` is how much of the family's strike offset this venue's strike
/// still needs to be in PM-US's terms, in the family's strike units.
fn key(f: &Family, r: &Read, date: i64, shift: i64) -> Option<Key> {
    let (name, artist) = (r.name.as_deref().map(slug).unwrap_or_default(), r.artist.as_deref().map(slug).unwrap_or_default());
    // A name that folds to nothing would pair with every other such name.
    if (r.name.is_some() && name.is_empty()) || (r.artist.is_some() && artist.is_empty()) {
        return None;
    }
    // "Above N-1" is "at least N" only on the scale the figure is published
    // on: above 89.5 is 90 or more, and no offset makes that "90.5 or more".
    if f.strike_offset != 0 && r.strike.is_some_and(|s| s % f.strike_unit != 0) {
        return None;
    }
    let (date, date0) = period(f, date, r.date0);
    Some(Key { date, date0, name, artist, strike: r.strike.map(|s| s + shift * f.strike_unit) })
}

fn kalshi_key(f: &Family, m: &KalshiMarket) -> Option<Key> {
    let mut caps = f.k_rules.capture(&m.rules_primary)?;
    if let Some(t) = &f.k_subtitle {
        caps.extend(t.capture(&m.subtitle)?);
    }
    let r = read(&caps)?;
    let agrees = |a: Option<i64>, b: Option<i64>| b.is_none() || a == b;
    let second = |t: &crate::template::Template| {
        let s = read(&t.capture(&m.rules_secondary)?)?;
        (agrees(r.date, s.date) && agrees(r.date0, s.date0)).then_some(())
    };
    f.k_secondary.iter().find_map(second)?;
    key(f, &r, r.date?, f.strike_offset)
}

/// `(film code, date)` when `slug` is one of this family's PM-US events.
fn pmus_event(f: &Family, slug: &str) -> Option<(String, i64)> {
    let (head, date) = slug.split_at_checked(slug.len().checked_sub(if f.event_month { 7 } else { 10 })?)?;
    let day = if f.event_month { month_tail(date)? } else { iso_day(date)? };
    // Each hole is one word of the slug, so `{mon}-` cannot swallow `hi-yr-`.
    let caps = f.event.capture(head)?;
    if !caps.iter().all(|(_, word)| word.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())) {
        return None;
    }
    let film = caps.into_iter().find(|(hole, _)| hole == "film").map(|(_, word)| word).unwrap_or_default();
    Some((film, day))
}

fn pmus_key(f: &Family, m: &PmusMarket, day: i64) -> Option<Key> {
    f.p_rules.iter().find_map(|t| {
        let r = read(&t.capture(&m.description)?)?;
        let date = match r.release {
            // The event is filed under the day the figure comes out. The text
            // must name that day, and the market is the period it names.
            Some(release) => (release == day).then_some(r.date)??,
            // A text that names a date must name the event's.
            None => (r.date.is_none() || r.date == Some(day)).then_some(day)?,
        };
        key(f, &r, date, 0)
    })
}

fn sample(text: &str) -> String {
    let t = ascii_text(text);
    if t.len() > 140 { format!("{}...", &t[..140]) } else { t }
}

/// One venue's side of a family: what each market reads as, whether it is
/// trading, and the registry pair that already holds it.
struct Side<'a, M> {
    markets: Vec<(Key, &'a M)>,
    name: fn(&M) -> &str,
    live: fn(&M) -> bool,
    venue: &'static str,
}

/// The trading markets that are the only one on their venue to read as their
/// key. Markets that are not trading count as twins too: one listed and not
/// yet open makes the other just as ambiguous. A twin of a market the registry
/// already pairs is flagged, because that pair was made before the twin existed.
fn unique<'a, M>(side: Side<'a, M>, held: &Held, flags: &mut BTreeSet<String>, notes: &mut Vec<String>) -> BTreeMap<Key, &'a M> {
    let mut by: BTreeMap<Key, Vec<&M>> = BTreeMap::new();
    for (k, m) in side.markets {
        by.entry(k).or_default().push(m);
    }
    by.into_iter()
        .filter_map(|(k, ms)| match ms.as_slice() {
            [one] => (side.live)(one).then_some((k, *one)),
            many => {
                let names = many.iter().map(|m| (side.name)(m)).collect::<Vec<_>>().join(" and ");
                notes.push(format!("{names} read as the same market, so none is paired"));
                for m in many {
                    if let Some(rel) = held.legs.get(&(side.venue.to_string(), (side.name)(m).to_string())) {
                        flags.insert(format!(
                            "{rel} holds {}, and {names} read as the same market: check which one {rel} means",
                            (side.name)(m)
                        ));
                    }
                }
                None
            }
        })
        .collect()
}

fn entry(f: &Family, k: &KalshiMarket, p: &PmusMarket, id: String, roll: Roll, today: &str) -> Entry {
    let leg = |venue: &str, market: &str| Leg {
        venue: venue.into(),
        market_id: market.into(),
        side: "yes".into(),
        role: "taker".into(),
    };
    let rolled = format!(
        "Rolled {today} by arb-roll: both venues' rule text is the {} template in config/rollers.yaml \
         word for word, apart from its date, strike and name. An agent read that template's text on \
         both venues on {}; the registry verdict is the whole tradable gate.",
        f.label(),
        f.read_on
    );
    Entry {
        id,
        kind: "cross-venue-equivalent".into(),
        legs: vec![leg("kalshi", &k.ticker), leg("polymarket_us", &p.slug)],
        direction: format!("outcome(kalshi {}) == outcome(polymarket_us {})", k.ticker, p.slug),
        rule_citations: Citations {
            kalshi: ascii_text(&k.rules_primary),
            polymarket_us: ascii_text(p.description.trim().lines().next().unwrap_or("")),
        },
        verdict: "equivalent-with-caveat".into(),
        caveats: std::iter::once(rolled).chain(f.caveats.iter().cloned()).collect(),
        vetted_by: "agent".into(),
        confidence: f.confidence.clone(),
        vetted_at: today.into(),
        oracle_risk: f.oracle_risk.clone(),
        tranche: "head".into(),
        category: f.category.clone(),
        roll,
    }
}

fn one_family(f: &Family, listing: &Listing, held: &Held, now: i64, today: &str, plan: &mut Plan) {
    let label = f.label();
    let mut flags: BTreeSet<String> = BTreeSet::new();
    let mut notes: Vec<String> = Vec::new();

    // ---- Kalshi: every market of the series, read against the template.
    let mut k_side = Vec::new();
    let mut k_others = Vec::new();
    let mut k_events: BTreeMap<&str, (usize, usize, &KalshiMarket)> = BTreeMap::new();
    for m in listing.kalshi.get(&f.series).into_iter().flatten() {
        let key = kalshi_key(f, m);
        if let Some(caps) = f.k_other.iter().filter(|_| key.is_none()).find_map(|t| t.capture(&m.rules_primary)) {
            k_others.push((m, caps));
            continue;
        }
        if m.status == "active" {
            let e = k_events.entry(m.event_ticker.as_str()).or_insert((0, 0, m));
            e.0 += 1;
            e.1 += usize::from(key.is_some());
        }
        if let Some(k) = key {
            k_side.push((k, m));
        }
    }
    for (event, (total, matched, first)) in &k_events {
        if *matched == 0 {
            flags.insert(format!(
                "{label}: none of the {total} market(s) of Kalshi event {event} reads as the template; \
                 {} says: {}",
                first.ticker,
                sample(&first.rules_primary)
            ));
        } else if matched < total {
            notes.push(format!("{label}: {} of {total} market(s) of {event} do not read as the template", total - matched));
        }
    }

    // ---- PM-US: every market of the family's events.
    let mut p_side = Vec::new();
    let mut event_of: HashMap<&str, (String, i64)> = HashMap::new();
    let mut p_events: BTreeMap<&str, (usize, usize, &PmusMarket)> = BTreeMap::new();
    for m in listing.pmus.get(&f.tag).into_iter().flatten() {
        let Some((film, day)) = pmus_event(f, &m.event_slug) else { continue };
        let key = pmus_key(f, m, day);
        if m.open {
            let e = p_events.entry(m.event_slug.as_str()).or_insert((0, 0, m));
            e.0 += 1;
            e.1 += usize::from(key.is_some());
        }
        if let Some(k) = key {
            event_of.insert(m.slug.as_str(), (film, day));
            p_side.push((k, m));
        }
    }
    for (event, (total, matched, first)) in &p_events {
        if *matched == 0 {
            flags.insert(format!(
                "{label}: none of the {total} market(s) of PM-US event {event} reads as the template; \
                 {} says: {}",
                first.slug,
                sample(&first.description)
            ));
        } else if matched < total {
            notes.push(format!("{label}: {} of {total} market(s) of {event} do not read as the template", total - matched));
        }
    }

    let k_by = unique(
        Side { markets: k_side, name: |m: &KalshiMarket| m.ticker.as_str(), live: |m| m.status == "active", venue: "kalshi" },
        held,
        &mut flags,
        &mut notes,
    );
    let p_by = unique(
        Side { markets: p_side, name: |m: &PmusMarket| m.slug.as_str(), live: |m| m.open, venue: "polymarket_us" },
        held,
        &mut flags,
        &mut notes,
    );

    // A market in another product's words is passed over, unless it names
    // the very period a PM-US market of this family does: that is this
    // family's market, reworded.
    for (m, caps) in k_others.iter().filter(|(m, _)| m.status == "active") {
        let Some(named) = read(caps).and_then(|r| Some(period(f, r.date?, r.date0))) else { continue };
        if let Some(p) = p_by.iter().find_map(|(k, p)| ((k.date, k.date0) == named).then_some(p)) {
            flags.insert(format!(
                "{label}: Kalshi event {} is in the words of another product of its series, yet names the period \
                 PM-US's {} does; a reworded rule, not paired",
                m.event_ticker, p.event_slug
            ));
        }
    }

    let (mut paired, mut already, mut late, mut added) = (0usize, 0usize, BTreeSet::new(), 0usize);
    for (key, k) in &k_by {
        let Some(p) = p_by.get(key) else { continue };
        paired += 1;
        let k_leg = held.legs.get(&("kalshi".to_string(), k.ticker.clone()));
        let p_leg = held.legs.get(&("polymarket_us".to_string(), p.slug.clone()));
        match (k_leg, p_leg) {
            (None, None) => {}
            (Some(a), Some(b)) if a == b => {
                already += 1;
                continue;
            }
            (a, b) => {
                notes.push(format!(
                    "{label}: {} / {} not added: {} is already paired in {}",
                    k.ticker,
                    p.slug,
                    if a.is_some() { &k.ticker } else { &p.slug },
                    a.or(b).map(String::as_str).unwrap_or("?"),
                ));
                continue;
            }
        }
        if k.exchange_index != 0 {
            flags.insert(format!(
                "{label}: {} is on Kalshi exchange index {}, where the account holds no cash; not added",
                k.event_ticker, k.exchange_index
            ));
            continue;
        }
        if !arb_core::fees::kalshi_series_fee_known(&k.ticker) {
            flags.insert(format!("{label}: no maker-fee row in arb_core::fees for this series; nothing added"));
            continue;
        }
        if let Some(src) = f.k_source.as_ref().filter(|src| !k.sources.contains(src)) {
            flags.insert(format!("{label}: {} does not name {src} as its settlement source; not added", k.event_ticker));
            continue;
        }
        if !k.ticker.is_ascii() || !p.slug.is_ascii() {
            flags.insert(format!("{label}: {} / {} is not plain ASCII; not added", k.ticker, p.slug));
            continue;
        }
        let Some((film, event_day)) = event_of.get(p.slug.as_str()) else { continue };
        let resolves = if f.by_release { *event_day } else { key.date + f.resolves_after };
        // The day the last figure comes out. With none on a weekend, a period
        // that ends on one was decided on the Friday.
        let mut reveal = resolves;
        while f.weekdays_only && weekend(reveal) {
            reveal -= 1;
        }
        // The day Kalshi's last trading second falls on: a close at 00:00 sharp
        // is the day before, like one at 23:59.
        let last_day = et_day(k.close_ts - 1);
        let gap = reveal - last_day;
        if !(0..=2).contains(&gap) {
            flags.insert(format!(
                "{label}: {} stops trading {}, {gap} day(s) before the {} its rule text resolves on; not added",
                k.event_ticker,
                fmt_z(k.close_ts),
                iso_from_day(reveal)
            ));
            continue;
        }
        let fill = |hole: &str| match hole {
            "strike" => key.strike.map(strike_key),
            "name" => Some(key.name.clone()),
            "film" => Some(film.clone()),
            _ => None,
        };
        let Some(id) = f.key.render(fill).map(|k| arb_core::roll::rel_id(&f.stem, resolves, &k)) else { continue };
        let iso = iso_from_day(resolves);
        if arb_core::resolve::resolve_date(&id) != Some((iso.as_str(), false)) {
            flags.insert(format!("{label}: {id} does not resolve on {iso} in this build; not added"));
            continue;
        }
        if held.ids.contains(&id) || plan.add.iter().any(|e| e.id == id) {
            flags.insert(format!("{label}: {id} is already taken by another pair; {} / {} not added", k.ticker, p.slug));
            continue;
        }
        // Whatever the family's rule, never later than the start of the day
        // the figure comes out: a venue that moved its close into that day
        // would otherwise carry the cutoff past the reveal.
        let stop = match f.stop {
            Stop::Midnight => et_midnight(last_day),
            Stop::HoursBeforeClose(h) => k.close_ts - h * 3600,
        }
        .min(et_midnight(reveal));
        if stop - now < MIN_LIFE_S {
            late.insert(format!("{} (entries stop {})", k.event_ticker, fmt_z(stop)));
            continue;
        }
        let windows = f
            .windows
            .iter()
            .map(|w| {
                let from = et_midnight(resolves - w.days_before_resolve);
                RollWindow { from, until: from + w.hours * 3600, why: w.why.clone() }
            })
            .filter(|w| w.until > now && w.from < stop)
            .collect();
        plan.add.push(entry(f, k, p, id, Roll { stop, why: f.why.clone(), windows }, today));
        added += 1;
    }
    for l in late {
        notes.push(format!("{label}: {l} is within {} minutes of its entry cutoff or past it; not added", MIN_LIFE_S / 60));
    }
    notes.push(format!(
        "{label}: {} Kalshi event(s), {} PM-US event(s), {paired} pair(s): {added} new, {already} already held",
        k_events.len(),
        p_events.len()
    ));
    plan.flagged.extend(flags);
    plan.notes.extend(notes);
}

/// `now` is epoch seconds and `today` its UTC date; both are passed in so a
/// test can pin them.
pub fn plan(families: &[Family], listing: &Listing, held: &Held, now: i64, today: &str) -> Plan {
    let mut plan = Plan::default();
    for f in families {
        one_family(f, listing, held, now, today, &mut plan);
    }
    plan.add.sort_by(|a, b| a.id.cmp(&b.id));
    plan
}

/// One row of the roller's blackout file.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Row {
    pub family: String,
    pub from: i64,
    pub until: Option<i64>,
    pub why: String,
}

/// The blackout rows for every rolled pair in the registry: per instance, its
/// bounded windows and then the open row that ends its entries. A row whose
/// window has already closed is dropped. `Err` names an entry that carries a
/// `roll` block and an id no rolled pair can have.
pub fn blackout_rows<'a>(rolled: impl Iterator<Item = (&'a str, &'a Roll)>, now: i64) -> Result<Vec<Row>, String> {
    let mut rows = BTreeSet::new();
    for (id, roll) in rolled {
        let (stem, day) = arb_core::roll::instance(id).ok_or_else(|| format!("{id} carries a roll block but is not a rolled id"))?;
        // Dashes on both sides: the trader matches a family as a substring, and
        // `gasw-26dec28` is also inside `njgasw-26dec28`.
        let family = format!("-{stem}-{}-", arb_core::roll::date_token(day));
        for w in roll.windows.iter().filter(|w| w.until > now) {
            rows.insert(Row { family: family.clone(), from: w.from, until: Some(w.until), why: w.why.clone() });
        }
        rows.insert(Row { family, from: roll.stop, until: None, why: roll.why.clone() });
    }
    // Bounded rows before the open row of the same family, families in order.
    let mut rows: Vec<Row> = rows.into_iter().collect();
    rows.sort_by(|a, b| (&a.family, a.until.is_none(), a.from).cmp(&(&b.family, b.until.is_none(), b.from)));
    Ok(rows)
}

/// The roller's blackout file, in the format `config/exit-blackouts.yaml` has.
pub fn blackout_yaml(rows: &[Row]) -> String {
    let quoted = |s: &str| format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""));
    let mut out = String::from(
        "# Written by arb-roll and rebuilt from config/registry.yaml on every run: do not edit.\n\
         # One open row per rolled instance, and a bounded row for each earlier reveal.\n",
    );
    if rows.is_empty() {
        out.push_str("[]\n");
    }
    for r in rows {
        out.push_str(&format!("\n- family: {}\n  from: {}\n", quoted(&r.family), fmt_z(r.from)));
        if let Some(u) = r.until {
            out.push_str(&format!("  until: {}\n", fmt_z(u)));
        }
        out.push_str(&format!("  why: {}\n  entries: true\n", quoted(&r.why)));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::parse_z;

    /// Both venues' listings of 2026-12-19, cut down to a few markets a family.
    const LISTING: &str = include_str!("../fixtures/listing.json");
    const GOLDEN: &str = include_str!("../fixtures/exit-blackouts.roll.yaml");

    fn families() -> Vec<Family> {
        crate::spec::parse(include_str!("../../../../config/rollers.yaml")).unwrap()
    }

    fn pages() -> crate::venues::Pages {
        serde_json::from_str(LISTING).unwrap()
    }

    fn now() -> i64 {
        parse_z("2026-12-19T23:00:00Z").unwrap()
    }

    fn planned(pages: &crate::venues::Pages, held: &Held, now: i64) -> Plan {
        let (listing, unread) = crate::venues::listing(pages);
        assert_eq!(unread, Vec::<String>::new());
        plan(&families(), &listing, held, now, "2026-12-19")
    }

    fn find<'a>(p: &'a Plan, id: &str) -> &'a Entry {
        p.add.iter().find(|e| e.id == id).unwrap_or_else(|| panic!("{id} not planned: {:?}", p.add.iter().map(|e| &e.id).collect::<Vec<_>>()))
    }

    fn legs(e: &Entry) -> (&str, &str) {
        (e.legs[0].market_id.as_str(), e.legs[1].market_id.as_str())
    }

    /// The fixture holds markets somebody paired by hand on 2026-12-19; the
    /// roller pairs the same legs, and leaves out what that pass left out.
    #[test]
    fn it_pairs_what_was_paired_by_hand_and_nothing_else() {
        let p = planned(&pages(), &Held::default(), now());
        assert_eq!(p.flagged, Vec::<String>::new());
        let ids: Vec<&str> = p.add.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "xvus-bbw-26dec29-album-christmas",
                "xvus-bbw-26dec29-album-ultimatechristmas",
                "xvus-bbw-26dec29-song-alliwantforchristmasisyou",
                "xvus-bbw-26dec29-song-feliznavidad",
                "xvus-bbw-26dec29-song-lastchristmas",
                "xvus-bbw-26dec29-top10-feliznavidad",
                "xvus-bbw-26dec29-top10-itsbeginningtolookalotlikechristmas",
                "xvus-bestaiwk-26dec21-anthropic",
                "xvus-bestaiwk-26dec21-google",
                "xvus-dslw-26dec21-gt5p04",
                "xvus-gasw-26dec21-gt3p34",
                "xvus-gasw-26dec21-gt3p36",
                "xvus-hormuz-26dec29-pk-ge4",
                "xvus-hormuz-26dec29-pk-ge9",
                "xvus-hormuz-26dec29-wk-ge14",
                "xvus-hormuz-26dec29-wk-ge18",
                "xvus-hormuz-26dec29-wk-ge24",
                "xvus-nflx-26dec22-movgl-badday",
                "xvus-nflx-26dec22-movus-drseussthegrinch",
                "xvus-nflx-26dec22-shwgl-trinityseason1",
                "xvus-nflx-26dec22-shwus-themurderofjonbenetramseylimitedseries",
                "xvus-nflx-26dec22-shwus-trinityseason1",
                "xvus-njgasw-26dec21-gt3p32",
                "xvus-rt-27jan11-artifi-ge87",
                "xvus-rt-27jan11-artifi-ge90",
            ]
        );
        // The legs of the hand-made pairs xvus-hormuz-26dec27-wk-ge18,
        // xvus-rt-artifi-27jan11-ge90 and xvus-bestai-wk26dec21-anthropic.
        assert_eq!(legs(find(&p, "xvus-hormuz-26dec29-wk-ge18")), ("KXHORMUZWEEKLY-26DEC27-T17", "stsc-hormuz-week-2026-12-27-ge18"));
        assert_eq!(legs(find(&p, "xvus-rt-27jan11-artifi-ge90")), ("KXRT-ART-89", "rotc-t-artifi-2027-01-11-gte90"));
        assert_eq!(legs(find(&p, "xvus-bestaiwk-26dec21-anthropic")), ("KXLLM1-26DEC21-ANTH", "aimrc-company1-wk-2026-12-21-anthro"));
        assert_eq!(legs(find(&p, "xvus-dslw-26dec21-gt5p04")), ("KXDIESELW-26DEC21-T5.04", "aaagaspc-usdsl-week-2026-12-21-gt5pt0400"));

        // Kalshi lists "Ultimate Christmas" twice, by Bing Crosby and by Frank
        // Sinatra, under one rule text; PM-US lists Crosby's. The artist in
        // Kalshi's subtitle picks the right one. Same for the two recordings of
        // "It's Beginning to Look a Lot Like Christmas", and for an accent
        // (Kalshi's "José Feliciano" is PM-US's "Jose Feliciano").
        assert_eq!(legs(find(&p, "xvus-bbw-26dec29-album-ultimatechristmas")), ("KXTOPALBUM-27JAN02-ULT", "ccrc-bilbrd-1album-2027-01-02-ultchr"));
        assert_eq!(
            legs(find(&p, "xvus-bbw-26dec29-top10-itsbeginningtolookalotlikechristmas")),
            ("KXRANKLISTSONGTOP10-27JAN02-ITSB", "ccpc-bilbrd-top10-xmas-2027-01-02-beglok")
        );

        // Left out, each for its own reason: Pendulum's strikes are one point
        // apart on the two venues (Kalshi "above 45" is PM-US "46 or more");
        // the head-to-head and popcorn events are other products; the monthly
        // AI event has no weekly partner; the GTA album is by "Various
        // Artists" on Kalshi and by "Soundtrack" on PM-US.
        for id in &ids {
            assert!(!id.contains("pendul") && !id.contains("dunpar") && !id.contains("26dec31") && !id.contains("grandtheft"), "{id}");
        }
        assert!(!p.notes.join("\n").contains("read as the same market"), "{:?}", p.notes);

        let e = find(&p, "xvus-gasw-26dec21-gt3p34");
        assert_eq!((e.verdict.as_str(), e.vetted_by.as_str(), e.vetted_at.as_str()), ("equivalent-with-caveat", "agent", "2026-12-19"));
        assert!(e.caveats[0].starts_with("Rolled 2026-12-19 by arb-roll: both venues' rule text is the KXAAAGASW template"));
        assert!(e.rule_citations.polymarket_us.ends_with("https://polymarketexchange.com/files/product-terms/AAAGASPC.pdf."));
        assert!(crate::registry_io::entries_yaml(&p.add).is_ascii());
        assert_eq!(find(&p, "xvus-nflx-26dec22-movus-drseussthegrinch").category.as_deref(), Some("culture"));
    }

    /// The cutoffs are the ones config/exit-blackouts.yaml carries for the same
    /// instances, written by hand from the venues' schedules.
    #[test]
    fn entries_stop_when_the_hand_written_rows_say() {
        let p = planned(&pages(), &Held::default(), now());
        let times = |id: &str| {
            let r = &find(&p, id).roll;
            (fmt_z(r.stop), r.windows.iter().map(|w| (fmt_z(w.from), fmt_z(w.until))).collect::<Vec<_>>())
        };
        let z = |a: &str, b: &str| vec![(a.to_string(), b.to_string())];
        // hormuz-26dec27, bbw-27jan02, nflx-26dec22, bestai-wk26dec21, rt-artifi-27jan11.
        assert_eq!(times("xvus-hormuz-26dec29-pk-ge9"), ("2026-12-29T05:00:00Z".into(), z("2026-12-22T05:00:00Z", "2026-12-23T05:00:00Z")));
        assert_eq!(times("xvus-bbw-26dec29-song-lastchristmas"), ("2026-12-27T05:00:00Z".into(), z("2026-12-20T05:00:00Z", "2026-12-23T05:00:00Z")));
        assert_eq!(times("xvus-nflx-26dec22-movgl-badday"), ("2026-12-21T05:00:00Z".into(), vec![]));
        assert_eq!(times("xvus-bestaiwk-26dec21-google"), ("2026-12-21T05:00:00Z".into(), vec![]));
        assert_eq!(times("xvus-rt-27jan11-artifi-ge90"), ("2027-01-10T15:00:00Z".into(), vec![]));
        // Kalshi stops trading the weekly fuel markets at 23:59 ET on 12-20.
        assert_eq!(times("xvus-gasw-26dec21-gt3p34"), ("2026-12-20T05:00:00Z".into(), vec![]));

        let rows = blackout_rows(p.add.iter().map(|e| (e.id.as_str(), &e.roll)), now()).unwrap();
        let yaml = blackout_yaml(&rows);
        if std::env::var_os("ARB_ROLL_BLESS").is_some() {
            std::fs::write(concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures/exit-blackouts.roll.yaml"), &yaml).unwrap();
        }
        assert_eq!(yaml, GOLDEN, "run with ARB_ROLL_BLESS=1 to rewrite the fixture the trader's test also reads");
        // One open row per instance, however many pairs it has; bounded first.
        let families: Vec<(&str, bool)> = rows.iter().map(|r| (r.family.as_str(), r.until.is_some())).collect();
        assert_eq!(
            families,
            [
                ("-bbw-26dec29-", true),
                ("-bbw-26dec29-", false),
                ("-bestaiwk-26dec21-", false),
                ("-dslw-26dec21-", false),
                ("-gasw-26dec21-", false),
                ("-hormuz-26dec29-", true),
                ("-hormuz-26dec29-", false),
                ("-nflx-26dec22-", false),
                ("-njgasw-26dec21-", false),
                ("-rt-27jan11-", false),
            ]
        );
        // A window that has closed is dropped; the cutoff never is.
        let later = blackout_rows(p.add.iter().map(|e| (e.id.as_str(), &e.roll)), parse_z("2026-12-23T05:00:00Z").unwrap()).unwrap();
        assert_eq!(later.len(), 8);
        assert!(later.iter().all(|r| r.until.is_none()));
        assert_eq!(blackout_yaml(&[]).lines().last(), Some("[]"));
        let orphan = Roll { stop: 0, why: "x".into(), windows: vec![] };
        assert!(blackout_rows([("xvus-gas-26dec-on31-gt3p20", &orphan)].into_iter(), now()).is_err());
    }

    #[test]
    fn a_pair_the_registry_holds_is_not_added_again() {
        let all = planned(&pages(), &Held::default(), now());
        let mut held = Held::default();
        for e in &all.add {
            // Under the ids the hand pass gave them, which the roller's differ from.
            let hand = format!("hand-{}", e.id);
            held.ids.insert(hand.clone());
            for l in &e.legs {
                held.legs.insert((l.venue.clone(), l.market_id.clone()), hand.clone());
            }
        }
        let p = planned(&pages(), &held, now());
        assert_eq!((p.add.len(), p.flagged.len()), (0, 0), "{:?}", p.flagged);
        assert!(p.notes.iter().any(|n| n == "KXRT: 2 Kalshi event(s), 2 PM-US event(s), 2 pair(s): 0 new, 2 already held"), "{:?}", p.notes);

        // One leg held by some other pair: not added, and said so.
        held.legs.insert(("kalshi".into(), "KXRT-ART-89".into()), "xvus-something-else".into());
        let p = planned(&pages(), &held, now());
        assert_eq!(p.add.len(), 0);
        assert!(p.notes.iter().any(|n| n.contains("KXRT-ART-89 is already paired in xvus-something-else")), "{:?}", p.notes);

        // An id that is taken by other legs is flagged, never reused.
        let mut held = Held::default();
        held.ids.insert("xvus-rt-27jan11-artifi-ge90".into());
        let p = planned(&pages(), &held, now());
        assert!(p.add.iter().all(|e| e.id != "xvus-rt-27jan11-artifi-ge90"));
        assert!(p.flagged.iter().any(|f| f.contains("xvus-rt-27jan11-artifi-ge90 is already taken")), "{:?}", p.flagged);
    }

    /// Edit the fixture's JSON text and plan again.
    fn with(edit: impl Fn(&str) -> String) -> Plan {
        let edited = edit(LISTING);
        assert_ne!(edited, LISTING, "the edit changed nothing");
        planned(&serde_json::from_str(&edited).unwrap(), &Held::default(), now())
    }

    fn has(p: &Plan, stem: &str) -> usize {
        p.add.iter().filter(|e| e.id.starts_with(&format!("xvus-{stem}-"))).count()
    }

    #[test]
    fn a_reworded_rule_is_flagged_and_not_paired() {
        // Kalshi turns "strictly greater than" into "at least" on weekly gas.
        let p = with(|l| l.replace("for United States are strictly greater than", "for United States are at least"));
        assert_eq!(has(&p, "gasw"), 0);
        assert_eq!(has(&p, "njgasw"), 1, "the other families are untouched");
        assert!(p.flagged.iter().any(|f| f.starts_with("KXAAAGASW: none of the 3 market(s) of Kalshi event KXAAAGASW-26DEC21 reads as the template")), "{:?}", p.flagged);

        // PM-US adds a sentence to the Hormuz weekly rules.
        let p = with(|l| l.replace("The market settles once IMF PortWatch publishes data for every date in the period.", "The market settles once IMF PortWatch publishes data for every date in the period. Revisions after settlement are ignored."));
        assert_eq!((has(&p, "hormuz-26dec29-wk"), has(&p, "hormuz-26dec29-pk")), (0, 2));
        assert!(p.flagged.iter().any(|f| f.contains("PM-US event hormuz-week-2026-12-27 reads as the template")), "{:?}", p.flagged);

        // Kalshi's second paragraph changes: the Netflix chart moves to Wednesday.
        let p = with(|l| l.replace("The Netflix charts are updated on Tuesday.", "The Netflix charts are updated on Wednesday."));
        assert_eq!(has(&p, "nflx"), 0);
        assert_eq!(p.flagged.iter().filter(|f| f.contains("KXNETFLIXRANK")).count(), 4, "{:?}", p.flagged);

        // The period in Kalshi's two paragraphs disagrees.
        let p = with(|l| l.replace("highest single-day count from Dec 21, 2026", "highest single-day count from Dec 22, 2026"));
        assert_eq!(has(&p, "hormuz-26dec29-pk"), 0);

        // A PM-US text that names another day than its event does.
        let p = with(|l| l.replace("or more on January 11, 2027 at 10:00 AM ET", "or more on January 18, 2027 at 10:00 AM ET"));
        assert_eq!(has(&p, "rt"), 0);
    }

    /// Plan after changing one field of every event of a Kalshi series.
    fn with_kalshi(series: &str, edit: impl Fn(&mut serde_json::Value)) -> Plan {
        let mut pages = pages();
        for e in pages.kalshi.get_mut(series).unwrap()[0]["events"].as_array_mut().unwrap() {
            edit(e);
        }
        planned(&pages, &Held::default(), now())
    }

    #[test]
    fn a_market_that_cannot_be_traded_safely_is_not_added() {
        use serde_json::json;
        // A Kalshi shard the account holds no cash on.
        let p = with_kalshi("KXRT", |e| {
            for m in e["markets"].as_array_mut().unwrap() {
                m["exchange_index"] = json!(3);
            }
        });
        assert_eq!(has(&p, "rt"), 0);
        assert!(p.flagged.iter().any(|f| f.contains("KXRT-ART is on Kalshi exchange index 3")), "{:?}", p.flagged);

        // Diesel's text does not name its source, so the event has to.
        let p = with_kalshi("KXDIESELW", |e| e["settlement_sources"] = json!([{"name": "EIA", "url": "https://www.eia.gov/"}]));
        assert_eq!(has(&p, "dslw"), 0);
        assert!(p.flagged.iter().any(|f| f.contains("KXDIESELW-26DEC21 does not name https://gasprices.aaa.com/")), "{:?}", p.flagged);

        // Kalshi stops trading a week before the date its text resolves on.
        let p = with_kalshi("KXHORMUZPEAK", |e| {
            for m in e["markets"].as_array_mut().unwrap() {
                m["close_time"] = json!("2026-12-20T15:00:00Z");
            }
        });
        assert_eq!((has(&p, "hormuz-26dec29-pk"), has(&p, "hormuz-26dec29-wk")), (0, 3));
        assert!(p.flagged.iter().any(|f| f.contains("9 day(s) before the 2026-12-29 its rule text resolves on")), "{:?}", p.flagged);

        // Kalshi has settled one market of the event.
        let p = with_kalshi("KXLLM1", |e| e["markets"][0]["status"] = json!("finalized"));
        assert_eq!(has(&p, "bestaiwk"), 1);

        // PM-US has closed a market that Kalshi still lists.
        let mut pages = pages();
        pages.pmus.get_mut("ai-rankings").unwrap()[0]["events"][0]["markets"][0]["closed"] = json!(true);
        assert_eq!(has(&planned(&pages, &Held::default(), now()), "bestaiwk"), 1);

        // A listing that does not say which shard a market is on is not read at all.
        let mut pages = self::pages();
        let e = &mut pages.kalshi.get_mut("KXRT").unwrap()[0]["events"][0];
        e.as_object_mut().unwrap().remove("exchange_index");
        e["markets"][0].as_object_mut().unwrap().remove("exchange_index");
        let (listing, unread) = crate::venues::listing(&pages);
        assert!(unread.len() == 1 && unread[0].starts_with("KXRT: ") && unread[0].contains("no exchange_index"), "{unread:?}");
        assert!(!listing.kalshi.contains_key("KXRT") && listing.kalshi.contains_key("KXLLM1"), "the other series are still read");
    }

    /// Change one field of one Kalshi market, found by ticker.
    fn set_kalshi(pages: &mut crate::venues::Pages, ticker: &str, field: &str, value: serde_json::Value) {
        let series = ticker.split('-').next().unwrap();
        for e in pages.kalshi.get_mut(series).unwrap()[0]["events"].as_array_mut().unwrap() {
            for m in e["markets"].as_array_mut().unwrap() {
                if m["ticker"] == ticker {
                    m[field] = value.clone();
                    return;
                }
            }
        }
        panic!("{ticker} is not in the fixture");
    }

    #[test]
    fn two_markets_under_one_text_are_never_guessed_between() {
        use serde_json::json;
        // Kalshi drops the artist from both "Ultimate Christmas" markets: the
        // subtitle no longer reads as the template, so neither can be paired.
        let mut pages = pages();
        set_kalshi(&mut pages, "KXTOPALBUM-27JAN02-ULT", "subtitle", json!(""));
        set_kalshi(&mut pages, "KXTOPALBUM-27JAN02-ULTI", "subtitle", json!(""));
        let p = planned(&pages, &Held::default(), now());
        assert!(p.add.iter().all(|e| !e.id.contains("ultimatechristmas")));

        // Both carry the same artist: twins, and neither is paired, whether or
        // not the second one is trading yet.
        for status in ["active", "initialized", "finalized"] {
            let mut pages = self::pages();
            set_kalshi(&mut pages, "KXTOPALBUM-27JAN02-ULTI", "subtitle", json!(":: Bing Crosby"));
            set_kalshi(&mut pages, "KXTOPALBUM-27JAN02-ULTI", "status", json!(status));
            let p = planned(&pages, &Held::default(), now());
            assert!(p.add.iter().all(|e| !e.id.contains("ultimatechristmas")), "{status}");
            assert!(p.notes.iter().any(|n| n.contains("KXTOPALBUM-27JAN02-ULT and KXTOPALBUM-27JAN02-ULTI read as the same market")), "{status}: {:?}", p.notes);

            // The registry paired one of them before its twin was listed.
            let mut held = Held::default();
            held.ids.insert("xvus-bbw-26dec29-album-ultimatechristmas".into());
            held.legs.insert(("kalshi".into(), "KXTOPALBUM-27JAN02-ULT".into()), "xvus-bbw-26dec29-album-ultimatechristmas".into());
            held.legs.insert(("polymarket_us".into(), "ccrc-bilbrd-1album-2027-01-02-ultchr".into()), "xvus-bbw-26dec29-album-ultimatechristmas".into());
            let p = planned(&pages, &held, now());
            assert!(
                p.flagged.iter().any(|f| f.starts_with("xvus-bbw-26dec29-album-ultimatechristmas holds KXTOPALBUM-27JAN02-ULT, and")),
                "{status}: {:?}",
                p.flagged
            );
        }

        // A market that is not trading is never paired itself.
        let mut pages = self::pages();
        set_kalshi(&mut pages, "KXTOPSONG-27JAN02-LAS", "status", json!("initialized"));
        assert!(planned(&pages, &Held::default(), now()).add.iter().all(|e| !e.id.contains("song-lastchristmas")));
    }

    #[test]
    fn an_offset_strike_must_be_a_whole_number() {
        // "Above 89.5" is 90 or more on a whole-number score; PM-US's "90.5 or
        // more" is 91 or more. The offset must not pair them.
        let p = with(|l| l.replace("score of above 89 on Jan 11, 2027", "score of above 89.5 on Jan 11, 2027").replace("score of 90 or more on January 11, 2027", "score of 90.5 or more on January 11, 2027"));
        let rt: Vec<&str> = p.add.iter().map(|e| e.id.as_str()).filter(|id| id.starts_with("xvus-rt-")).collect();
        assert_eq!(rt, ["xvus-rt-27jan11-artifi-ge87"]);
        // Fuel strikes have no offset and are fractions on both venues.
        assert_eq!(has(&p, "gasw"), 2);
    }

    #[test]
    fn the_cutoff_is_the_day_of_kalshis_last_trading_second() {
        use serde_json::json;
        let stop = |close: &str| {
            let p = with_kalshi("KXAAAGASW", |e| {
                for m in e["markets"].as_array_mut().unwrap() {
                    m["close_time"] = json!(close);
                }
            });
            fmt_z(find(&p, "xvus-gasw-26dec21-gt3p34").roll.stop)
        };
        // 23:59 ET on the 20th, as listed, and 00:00 ET on the 21st sharp: the
        // same last day of trading, so the same cutoff.
        assert_eq!(stop("2026-12-21T04:59:00Z"), "2026-12-20T05:00:00Z");
        assert_eq!(stop("2026-12-21T05:00:00Z"), "2026-12-20T05:00:00Z");
        // A close during the figure's own day never puts the cutoff later than
        // the start of that day.
        assert_eq!(stop("2026-12-21T15:00:00Z"), "2026-12-21T05:00:00Z");
    }

    #[test]
    fn an_instance_at_its_cutoff_is_not_added() {
        // Weekly fuel stops at 05:00Z on 12-20: an hour and a second before is in, an hour before is out.
        let stop = parse_z("2026-12-20T05:00:00Z").unwrap();
        let p = planned(&pages(), &Held::default(), stop - MIN_LIFE_S);
        assert_eq!(has(&p, "gasw") + has(&p, "njgasw") + has(&p, "dslw"), 4);
        let p = planned(&pages(), &Held::default(), stop - MIN_LIFE_S + 1);
        assert_eq!(has(&p, "gasw") + has(&p, "njgasw") + has(&p, "dslw"), 0);
        assert!(p.notes.iter().any(|n| n.starts_with("KXAAAGASW: KXAAAGASW-26DEC21 (entries stop 2026-12-20T05:00:00Z) is within 60 minutes")), "{:?}", p.notes);
        assert_eq!(has(&p, "hormuz"), 5, "a later family is still added");
        // The Billboard window that has already closed is not carried.
        let p = planned(&pages(), &Held::default(), parse_z("2026-12-24T00:00:00Z").unwrap());
        assert!(find(&p, "xvus-bbw-26dec29-song-lastchristmas").roll.windows.is_empty());
    }

    /// A daily market opens the morning before its figure and Kalshi stops
    /// trading it that night, before AAA publishes anything for the date.
    /// The weekly families' "00:00 ET on the last trading day" would stop it
    /// before it opened; it stops an hour before Kalshi does.
    #[test]
    fn a_daily_instance_trades_until_an_hour_before_kalshi_stops() {
        // Both venues' listings of 2026-12-21, cut down to three markets.
        let pages: crate::venues::Pages = serde_json::from_str(include_str!("../fixtures/listing-daily.json")).unwrap();
        let p = planned(&pages, &Held::default(), parse_z("2026-12-21T13:05:00Z").unwrap());
        let ids: Vec<&str> = p.add.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ids, ["xvus-dsld-26dec22-gt4p97", "xvus-gasd-26dec22-gt3p30", "xvus-gasd-26dec22-gt3p305"]);
        assert_eq!(p.flagged, Vec::<String>::new());
        let e = find(&p, "xvus-gasd-26dec22-gt3p305");
        assert_eq!(legs(e), ("KXAAAGASD-26DEC22-3.3050", "aaagaspc-usgas-day-2026-12-22-gt3pt3050"));
        // Kalshi stops at 23:59 ET on the 21st.
        assert_eq!(fmt_z(e.roll.stop), "2026-12-22T03:59:00Z");
        assert!(e.roll.windows.is_empty());
        assert_eq!(arb_core::resolve::resolve_date(&e.id).map(|d| d.0), Some("2026-12-22"));
        // Past its cutoff it is not added, whatever status the venue shows.
        let p = planned(&pages, &Held::default(), parse_z("2026-12-22T13:05:00Z").unwrap());
        assert_eq!(p.add.len(), 0);

        // Were Kalshi to trade it into the day of the figure, the cutoff would
        // still be the start of that day, before AAA publishes.
        let mut moved: crate::venues::Pages = serde_json::from_str(include_str!("../fixtures/listing-daily.json")).unwrap();
        for t in ["KXAAAGASD-26DEC22-3.3000", "KXAAAGASD-26DEC22-3.3050"] {
            set_kalshi(&mut moved, t, "close_time", serde_json::json!("2026-12-22T15:00:00Z"));
        }
        let p = planned(&moved, &Held::default(), parse_z("2026-12-21T13:05:00Z").unwrap());
        assert_eq!(fmt_z(find(&p, "xvus-gasd-26dec22-gt3p305").roll.stop), "2026-12-22T05:00:00Z");
    }

    /// Every Monday's price has a weekly and a daily market with the same rule
    /// text, date and strike on both venues. A family reads only its own
    /// Kalshi series and its own PM-US events, so each pairs within itself
    /// and neither counts the other's markets as duplicates of its own.
    #[test]
    fn a_weekly_and_a_daily_market_for_one_date_are_two_pairs() {
        // The daily fixture, moved to the weekly fixture's date and strike.
        let daily = include_str!("../fixtures/listing-daily.json")
            .replace("26DEC22", "26DEC21")
            .replace("2026-12-22", "2026-12-21")
            .replace("Dec 22, 2026", "Dec 21, 2026")
            .replace("December 22, 2026", "December 21, 2026")
            .replace("3.3000", "3.3400")
            .replace("gt3pt3000", "gt3pt3400");
        let daily: crate::venues::Pages = serde_json::from_str(&daily).unwrap();
        let mut both = pages();
        both.kalshi.extend(daily.kalshi);
        both.pmus.get_mut("gas").unwrap().extend(daily.pmus["gas"].iter().cloned());
        let p = planned(&both, &Held::default(), now());
        assert_eq!(p.flagged, Vec::<String>::new());
        assert_eq!(legs(find(&p, "xvus-gasw-26dec21-gt3p34")), ("KXAAAGASW-26DEC21-3.3400", "aaagaspc-usgas-week-2026-12-21-gt3pt3400"));
        assert_eq!(legs(find(&p, "xvus-gasd-26dec21-gt3p34")), ("KXAAAGASD-26DEC21-3.3400", "aaagaspc-usgas-day-2026-12-21-gt3pt3400"));
    }

    /// Both venues' listings of 2026-12-21 for the monthly families, cut down
    /// to a few markets each. What a family must pass over is left in: the
    /// January CPI Kalshi lists a year ahead, the quarter's Treasury range in
    /// the month's series, and PM-US's year-long unemployment event and
    /// one-day Treasury event.
    fn monthly() -> crate::venues::Pages {
        serde_json::from_str(include_str!("../fixtures/listing-monthly.json")).unwrap()
    }

    fn monthly_now() -> i64 {
        parse_z("2026-12-21T22:00:00Z").unwrap()
    }

    /// Text replaced throughout some Kalshi series and PM-US tags of `pages`.
    fn reword(pages: &mut crate::venues::Pages, kalshi: &[&str], pmus: &[&str], edits: &[(&str, &str)]) {
        let swap = |v: &mut Vec<serde_json::Value>| {
            let mut text = serde_json::to_string(v).unwrap();
            for (from, to) in edits {
                assert!(text.contains(from), "{from:?} is not in the fixture");
                text = text.replace(from, to);
            }
            *v = serde_json::from_str(&text).unwrap();
        };
        kalshi.iter().for_each(|s| swap(pages.kalshi.get_mut(*s).unwrap()));
        pmus.iter().for_each(|t| swap(pages.pmus.get_mut(*t).unwrap()));
    }

    fn ids_of<'a>(p: &'a Plan, stem: &str) -> Vec<&'a str> {
        p.add.iter().map(|e| e.id.as_str()).filter(|id| id.starts_with(&format!("xvus-{stem}-"))).collect()
    }

    /// The fixture's markets were paired by hand on 2026-12-12 and 12-19 as
    /// `xvus-cpi-26dec-*`, `-nfp-`, `-u3-`, `-gas-`, `-dsl-` and `-ust-`. The
    /// roller pairs the same legs and stops their entries when the
    /// hand-written rows of config/exit-blackouts.yaml do.
    #[test]
    fn the_monthly_families_pair_what_was_paired_by_hand() {
        let p = planned(&monthly(), &Held::default(), monthly_now());
        assert_eq!(p.flagged, Vec::<String>::new());
        let ids: Vec<&str> = p.add.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "xvus-cpim-27jan13-coremom-gt0p30",
                "xvus-cpim-27jan13-coreyoy-gt3p10",
                "xvus-cpim-27jan13-mom-gt0",
                "xvus-cpim-27jan13-mom-gt0p30",
                "xvus-cpim-27jan13-mom-gtn0p10",
                "xvus-cpim-27jan13-yoy-gt3p30",
                "xvus-dslm-26dec31-gt5",
                "xvus-gasm-26dec31-max-gt3p60",
                "xvus-gasm-26dec31-min-lt3p05",
                "xvus-gasm-26dec31-on-gt3p20",
                "xvus-gasm-26dec31-on-gt3p30",
                "xvus-nfpm-27jan08-gt0",
                "xvus-nfpm-27jan08-gt100000",
                "xvus-u3m-27jan08-gt4p10",
                "xvus-ustm-26dec31-10y-hi-gte5p15",
                "xvus-ustm-26dec31-10y-lo-lte4p75",
                "xvus-ustm-26dec31-2y-lo-lte4p45",
            ]
        );
        // A month and a release day: the id carries the day the figure comes
        // out, which only PM-US's text and slug name. A negative strike, and
        // one with a thousands comma on both venues.
        assert_eq!(legs(find(&p, "xvus-cpim-27jan13-mom-gtn0p10")), ("KXCPI-26DEC-T-0.1", "cpic-uscpi-dec-mom-2027-01-13-gtneg0pt1pct"));
        assert_eq!(legs(find(&p, "xvus-nfpm-27jan08-gt100000")), ("KXPAYROLLS-26DEC-T100000", "nfpc-usnfp-sa-december-2027-01-08-gt100k"));
        assert_eq!(legs(find(&p, "xvus-gasm-26dec31-max-gt3p60")), ("KXAAAGASMAXM-26DEC31-3.60", "aaagaspc-usgas-highm-2026-12-31-gt3pt6000"));
        // Kalshi's "above 5.14" is PM-US's "5.15 or more", and "below 4.46"
        // is "4.45 or less": a hundredth, the step Treasury publishes in.
        assert_eq!(legs(find(&p, "xvus-ustm-26dec31-10y-hi-gte5p15")), ("KX10YRDIRHM-26DEC31H-T5.14", "tenyc-10yr-hi-mth-12-2026-gte5pt15"));
        assert_eq!(legs(find(&p, "xvus-ustm-26dec31-2y-lo-lte4p45")), ("KX2YRDIRLM-26DEC31L-T4.46", "twoyc-2yr-lw-mth-12-2026-lte4pt45"));

        let stop = |id: &str| fmt_z(find(&p, id).roll.stop);
        let resolves = |id: &str| arb_core::resolve::resolve_date(id).map(|d| d.0);
        // `cpi-26dec`: 00:00 ET on the day of the print.
        assert_eq!((stop("xvus-cpim-27jan13-mom-gt0"), resolves("xvus-cpim-27jan13-mom-gt0")), ("2027-01-13T05:00:00Z".into(), Some("2027-01-13")));
        assert_eq!(stop("xvus-cpim-27jan13-coreyoy-gt3p10"), "2027-01-13T05:00:00Z", "Kalshi closes the core markets four minutes earlier");
        // `nfp-26dec` and `u3-26dec`.
        assert_eq!(stop("xvus-nfpm-27jan08-gt0"), "2027-01-08T05:00:00Z");
        assert_eq!(stop("xvus-u3m-27jan08-gt4p10"), "2027-01-08T05:00:00Z");
        // `gas-26dec` and `dsl-26dec`: Kalshi stops at 23:59 ET on the 30th.
        assert_eq!((stop("xvus-gasm-26dec31-on-gt3p30"), resolves("xvus-gasm-26dec31-on-gt3p30")), ("2026-12-30T05:00:00Z".into(), Some("2026-12-31")));
        assert_eq!(stop("xvus-gasm-26dec31-min-lt3p05"), "2026-12-30T05:00:00Z");
        assert_eq!(stop("xvus-dslm-26dec31-gt5"), "2026-12-30T05:00:00Z");
        // `ust-26dec`: Kalshi stops at 15:30 ET on the 31st.
        assert_eq!(stop("xvus-ustm-26dec31-10y-lo-lte4p75"), "2026-12-31T05:00:00Z");
        // One open row an instance, whatever number of families share its stem.
        let rows = blackout_rows(p.add.iter().map(|e| (e.id.as_str(), &e.roll)), monthly_now()).unwrap();
        let families: Vec<&str> = rows.iter().map(|r| r.family.as_str()).collect();
        assert_eq!(families, ["-cpim-27jan13-", "-dslm-26dec31-", "-gasm-26dec31-", "-nfpm-27jan08-", "-u3m-27jan08-", "-ustm-26dec31-"]);

        // Passed over, and none of it a reworded rule: see `monthly`.
        let notes = p.notes.join("\n");
        assert!(!notes.contains("do not read as the template"), "{notes}");
        assert!(notes.contains("KXCPI: 2 Kalshi event(s), 1 PM-US event(s), 3 pair(s)"), "{notes}");
        assert!(notes.contains("KX10YRDIRHM: 1 Kalshi event(s), 1 PM-US event(s), 1 pair(s)"), "{notes}");
        assert!(notes.contains("KXU3: 1 Kalshi event(s), 1 PM-US event(s), 1 pair(s)"), "{notes}");
        assert!(crate::registry_io::entries_yaml(&p.add).is_ascii());

        // Held by hand under the old ids, nothing is added a second time.
        let mut held = Held::default();
        for e in &p.add {
            for l in &e.legs {
                held.legs.insert((l.venue.clone(), l.market_id.clone()), format!("hand-{}", e.id));
            }
        }
        let again = planned(&monthly(), &held, monthly_now());
        assert_eq!((again.add.len(), again.flagged.len()), (0, 0));
    }

    /// Kalshi's Treasury range runs from the month's first calendar day to its
    /// last business day; PM-US names the calendar month. October 2026 was
    /// "Oct 1, 2026 and Oct 30, 2026" on Kalshi. No rate is published on a
    /// weekend, so the two are one period, and only then.
    #[test]
    fn a_month_that_stops_on_a_friday_is_the_whole_month() {
        const K: [&str; 3] = ["KX10YRDIRHM", "KX10YRDIRLM", "KX2YRDIRLM"];
        let moved = |first: &str, last: &str, close: &str, month: &str, tail: &str| {
            let mut pages = monthly();
            reword(&mut pages, &K, &[], &[("Dec 1, 2026", first), ("Dec 31, 2026", last), ("2026-12-31T20:30:00Z", close)]);
            reword(&mut pages, &[], &["treasuries"], &[("December, 2026", month), ("mth-12-2026", tail)]);
            planned(&pages, &Held::default(), monthly_now())
        };
        // January 2027 ends on a Sunday; its last business day is the 29th.
        let p = moved("Jan 1, 2027", "Jan 29, 2027", "2027-01-29T20:30:00Z", "January, 2027", "mth-01-2027");
        assert_eq!(p.flagged, Vec::<String>::new());
        assert_eq!(ids_of(&p, "ustm"), ["xvus-ustm-27jan31-10y-hi-gte5p15", "xvus-ustm-27jan31-10y-lo-lte4p75", "xvus-ustm-27jan31-2y-lo-lte4p45"]);
        let e = find(&p, "xvus-ustm-27jan31-10y-hi-gte5p15");
        assert_eq!(legs(e), ("KX10YRDIRHM-26DEC31H-T5.14", "tenyc-10yr-hi-mth-01-2027-gte5pt15"));
        // Entries stop at the start of Kalshi's last trading day, the Friday.
        assert_eq!(fmt_z(e.roll.stop), "2027-01-29T05:00:00Z");
        // The month's last rate is the Friday's, and that is the day the
        // cutoff guards. A Kalshi close on the Thursday is a day ahead of it,
        // and entries stop with Kalshi.
        let p = moved("Jan 1, 2027", "Jan 29, 2027", "2027-01-28T20:30:00Z", "January, 2027", "mth-01-2027");
        assert_eq!(p.flagged, Vec::<String>::new());
        assert_eq!(fmt_z(find(&p, "xvus-ustm-27jan31-10y-hi-gte5p15").roll.stop), "2027-01-28T05:00:00Z");
        // A Kalshi that traded on into the Saturday would be trading with the
        // Friday's rate out, and a cutoff at Saturday 00:00 ET would come
        // after it. Flagged, as any close after the figure's day is.
        let p = moved("Jan 1, 2027", "Jan 29, 2027", "2027-01-30T15:00:00Z", "January, 2027", "mth-01-2027");
        assert_eq!(ids_of(&p, "ustm"), Vec::<&str>::new());
        assert_eq!(p.flagged.len(), 3, "{:?}", p.flagged);
        assert!(p.flagged.iter().all(|f| f.contains("-1 day(s) before the 2027-01-29")), "{:?}", p.flagged);
        // August 2027 starts on a Sunday, and Kalshi might start on the Monday.
        let p = moved("Aug 2, 2027", "Aug 31, 2027", "2027-08-31T19:30:00Z", "August, 2027", "mth-08-2027");
        assert_eq!(ids_of(&p, "ustm").len(), 3);
        // July 2027 ends on a Saturday, as October 2026 did. The period is
        // still July's, and the pair is dated to July's last day.
        let p = moved("Jul 1, 2027", "Jul 30, 2027", "2027-07-30T19:30:00Z", "July, 2027", "mth-07-2027");
        assert_eq!(ids_of(&p, "ustm"), ["xvus-ustm-27jul31-10y-hi-gte5p15", "xvus-ustm-27jul31-10y-lo-lte4p75", "xvus-ustm-27jul31-2y-lo-lte4p45"]);

        // A range that leaves out a business day is not the month. Each of
        // these is two other periods and not a pair gone wrong, so nothing
        // is flagged either. The 28th is a Thursday, and the Friday's rate
        // counts on PM-US:
        let apart = |p: Plan| assert_eq!((ids_of(&p, "ustm").len(), p.flagged.len()), (0, 0), "{:?} {:?}", p.add.len(), p.flagged);
        apart(moved("Jan 1, 2027", "Jan 28, 2027", "2027-01-28T20:30:00Z", "January, 2027", "mth-01-2027"));
        // July 2027 ends on a Saturday, and a range to the Thursday leaves
        // out the Friday, however close to the month's end it stops.
        apart(moved("Jul 1, 2027", "Jul 29, 2027", "2027-07-29T19:30:00Z", "July, 2027", "mth-07-2027"));
        // A start on the Tuesday leaves out Monday the 2nd.
        apart(moved("Aug 3, 2027", "Aug 31, 2027", "2027-08-31T19:30:00Z", "August, 2027", "mth-08-2027"));
        // May 2027 ends on a Monday. It is a holiday, and nothing here knows
        // that: with a weekday between the two ends the month is not paired,
        // and nothing says so. It is found as any unpaired market is.
        apart(moved("May 1, 2027", "May 28, 2027", "2027-05-28T19:30:00Z", "May, 2027", "mth-05-2027"));
        // Another month on the two venues.
        apart(moved("Jan 1, 2027", "Jan 29, 2027", "2027-01-29T20:30:00Z", "February, 2027", "mth-02-2027"));
        // The fuel families are published every day and take no such
        // latitude: a range to Friday the 25th is not one to Sunday the 27th.
        let mut pages = monthly();
        reword(&mut pages, &["KXAAAGASMAXM"], &[], &[("through December 31, 2026", "through December 25, 2026"), ("2026-12-31T04:59:00Z", "2026-12-25T04:59:00Z")]);
        let to_27th = ("$3.6000 for any date from December 1, 2026 to December 31, 2026", "$3.6000 for any date from December 1, 2026 to December 27, 2026");
        reword(&mut pages, &[], &["gas"], &[to_27th, ("usgas-highm-2026-12-31", "usgas-highm-2026-12-27")]);
        let p = planned(&pages, &Held::default(), monthly_now());
        assert_eq!(p.flagged, Vec::<String>::new());
        assert!(!p.add.iter().any(|e| e.id.contains("-max-")));
        assert_eq!(ids_of(&p, "gasm").len(), 3, "the month's low and its last day are as they were");
    }

    /// The quarter's Treasury range is listed under the month's series. It is
    /// another product and is passed over. The month's own market written in
    /// the quarter's words is a reworded rule, and a person hears of it.
    #[test]
    fn a_month_in_a_sibling_products_words_is_flagged() {
        let mut pages = monthly();
        reword(&mut pages, &["KX10YRDIRHM"], &[], &[("for the 10-year U.S. Treasury is above", "for the 10Y U.S. Treasury is above")]);
        let p = planned(&pages, &Held::default(), monthly_now());
        assert!(!p.add.iter().any(|e| e.id.contains("-10y-hi-")));
        assert_eq!(p.flagged.len(), 1, "{:?}", p.flagged);
        assert!(p.flagged[0].contains("KX10YRDIRHM-26DEC31H") && p.flagged[0].contains("10yr-hi-mth-12-2026"), "{:?}", p.flagged);
        assert_eq!(ids_of(&p, "ustm").len(), 2);
    }

    /// PM-US files a CPI or jobs event under the day the figure comes out and
    /// names that day in its text. A text and a slug that disagree are not
    /// one release.
    #[test]
    fn the_release_day_is_the_one_in_pm_uss_slug_and_text() {
        let mut pages = monthly();
        reword(&mut pages, &[], &["cpi"], &[("scheduled for release on January 13, 2027", "scheduled for release on January 14, 2027")]);
        let p = planned(&pages, &Held::default(), monthly_now());
        assert_eq!(ids_of(&p, "cpim"), Vec::<&str>::new());
        assert_eq!(p.flagged.iter().filter(|f| f.contains("reads as the template")).count(), 4, "{:?}", p.flagged);
        assert_eq!(ids_of(&p, "nfpm").len(), 2);

        // The month in PM-US's text is the market: December's event does not
        // pair with Kalshi's January.
        let mut pages = monthly();
        reword(&mut pages, &["KXCPI"], &[], &[("in December 2026,", "in March 2027,")]);
        let p = planned(&pages, &Held::default(), monthly_now());
        assert_eq!(ids_of(&p, "cpim").iter().filter(|id| id.contains("-mom-")).count(), 0);

        // A Kalshi close moved to the day after the print is flagged, not
        // given a cutoff a day late.
        let mut pages = monthly();
        set_kalshi(&mut pages, "KXU3-26DEC-T4.1", "close_time", serde_json::json!("2027-01-09T13:29:00Z"));
        let p = planned(&pages, &Held::default(), monthly_now());
        assert_eq!(ids_of(&p, "u3m"), Vec::<&str>::new());
        assert!(p.flagged.iter().any(|f| f.starts_with("KXU3: KXU3-26DEC stops trading")), "{:?}", p.flagged);
    }

    /// Kalshi's payrolls and unemployment markets have carried two secondary
    /// texts under one primary text, and PM-US two links to its product
    /// terms. Each was read; anything else is still a reworded rule.
    #[test]
    fn a_wording_read_on_an_earlier_instance_still_pairs() {
        let with = |edit: &dyn Fn(&mut crate::venues::Pages)| {
            let mut pages = monthly();
            edit(&mut pages);
            planned(&pages, &Held::default(), monthly_now())
        };
        // November's unemployment market had no secondary text at all.
        let p = with(&|pg| set_kalshi(pg, "KXU3-26DEC-T4.1", "rules_secondary", serde_json::json!("")));
        assert_eq!((ids_of(&p, "u3m"), p.flagged.len()), (vec!["xvus-u3m-27jan08-gt4p10"], 0));
        let p = with(&|pg| set_kalshi(pg, "KXU3-26DEC-T4.1", "rules_secondary", serde_json::json!("Revisions will be used.")));
        assert_eq!(ids_of(&p, "u3m"), Vec::<&str>::new());
        assert!(p.flagged.iter().any(|f| f.contains("Kalshi event KXU3-26DEC reads as the template")), "{:?}", p.flagged);
        // November's payrolls markets said when they close.
        let closes = "The market closes at 8:29 AM ET on the expected date of the data release.";
        let p = with(&|pg| ["KXPAYROLLS-26DEC-T0", "KXPAYROLLS-26DEC-T100000"].iter().for_each(|t| set_kalshi(pg, t, "rules_secondary", serde_json::json!(closes))));
        assert_eq!((ids_of(&p, "nfpm").len(), p.flagged.len()), (2, 0));
        // October's payrolls event linked the dated copy of the terms.
        let terms = "https://polymarketexchange.com/files/product-terms/NFPC.pdf";
        let p = with(&|pg| reword(pg, &[], &["jobs"], &[(terms, "https://www.polymarketexchange.com/files/products/PMUS%20-%20NFPC%20-%20(2026.04.03).pdf")]));
        assert_eq!((ids_of(&p, "nfpm").len(), p.flagged.len()), (2, 0));
        let p = with(&|pg| reword(pg, &[], &["jobs"], &[(terms, "https://polymarketexchange.com/files/product-terms/NFPC-2.pdf")]));
        assert_eq!(ids_of(&p, "nfpm"), Vec::<&str>::new());
        assert_eq!(p.flagged.len(), 1, "{:?}", p.flagged);
    }

    #[test]
    fn an_offset_strike_must_be_on_the_figures_own_step() {
        // Treasury publishes hundredths: "above 5.145" is not "5.155 or more".
        let mut pages = monthly();
        reword(&mut pages, &["KX10YRDIRHM"], &[], &[("above 5.14%", "above 5.145%")]);
        reword(&mut pages, &[], &["treasuries"], &[("greater than or equal to 5.15%", "greater than or equal to 5.155%")]);
        let p = planned(&pages, &Held::default(), monthly_now());
        assert_eq!(ids_of(&p, "ustm"), ["xvus-ustm-26dec31-10y-lo-lte4p75", "xvus-ustm-26dec31-2y-lo-lte4p45"]);
    }
}
