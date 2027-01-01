//! The event side of maker-exit: live books, wakes, and announcement blackouts.
//!
//! A resting exit is a free option to whoever sees the other venue move first.
//! Kalshi leads and PM-US follows by seconds (2026-09-30 08:30: Kalshi repriced
//! 0.55 -> 0.61 and our PM-US ask at 0.57 was swept six seconds later), so an
//! exit checked on a timer is an exit that gets picked off. The engine therefore
//! hands every book change to [`book_changed`] and every fill of an exit order
//! to [`wake_fill`], and the scheduler's reactor re-checks exactly the lots
//! those events touch, against the book as it is now.
use super::*;
use std::sync::{Arc, OnceLock, RwLock};

/// One market's book as the exit path reads it: the same four facts the tick
/// publish carries, kept per market so one book event replaces one entry.
#[derive(Debug)]
pub(super) struct LiveBook {
    venue: Venue,
    bid: Option<String>,
    ask: Option<String>,
    bids: Option<Vec<Level>>,
    asks: Option<Vec<Level>>,
}

/// Market -> its current book. Replaced wholesale by the engine's tick
/// publish, patched per market by [`book_changed`], emptied by
/// [`clear_live_books`]. Entries are `Arc`s so a reader copies pointers under
/// the lock, never ladders: the engine takes this lock on every book event.
static LIVE: Mutex<BTreeMap<String, Arc<LiveBook>>> = Mutex::new(BTreeMap::new());

/// Markets a busy lot rests on or closes on. The engine wakes the reactor for
/// a book change only on these.
static WATCHED: RwLock<BTreeSet<String>> = RwLock::new(BTreeSet::new());

/// Market -> venue ids of orders reported filled there (empty: the book moved).
/// Coalesces bursts: the reactor takes the whole map per wake, so a thousand
/// deltas on one market are one check.
static DIRTY: Mutex<BTreeMap<String, BTreeSet<String>>> = Mutex::new(BTreeMap::new());

fn notify() -> &'static tokio::sync::Notify {
    static N: OnceLock<tokio::sync::Notify> = OnceLock::new();
    N.get_or_init(tokio::sync::Notify::new)
}

/// Move the book maps out of a published view into [`LIVE`].
pub(super) fn take_books(view: &mut EngineView) -> BTreeMap<String, Arc<LiveBook>> {
    fn entry(out: &mut BTreeMap<String, LiveBook>, m: String, venue: Venue) -> &mut LiveBook {
        out.entry(m).or_insert(LiveBook { venue, bid: None, ask: None, bids: None, asks: None })
    }
    let mut out = BTreeMap::new();
    for (m, p) in std::mem::take(&mut view.pm_ask) {
        entry(&mut out, m, Venue::PolymarketUs).ask = Some(p);
    }
    for (m, p) in std::mem::take(&mut view.pm_bid) {
        entry(&mut out, m, Venue::PolymarketUs).bid = Some(p);
    }
    for (m, l) in std::mem::take(&mut view.pm_ask_depth) {
        entry(&mut out, m, Venue::PolymarketUs).asks = Some(l);
    }
    for (m, l) in std::mem::take(&mut view.pm_bid_depth) {
        entry(&mut out, m, Venue::PolymarketUs).bids = Some(l);
    }
    for (m, p) in std::mem::take(&mut view.k_ask) {
        entry(&mut out, m, Venue::Kalshi).ask = Some(p);
    }
    for (m, p) in std::mem::take(&mut view.k_bid) {
        entry(&mut out, m, Venue::Kalshi).bid = Some(p);
    }
    for (m, l) in std::mem::take(&mut view.k_ask_depth) {
        entry(&mut out, m, Venue::Kalshi).asks = Some(l);
    }
    for (m, l) in std::mem::take(&mut view.k_bid_depth) {
        entry(&mut out, m, Venue::Kalshi).bids = Some(l);
    }
    out.into_iter().map(|(m, b)| (m, Arc::new(b))).collect()
}

pub(super) fn replace_live(books: BTreeMap<String, Arc<LiveBook>>) {
    if let Ok(mut g) = LIVE.lock() {
        *g = books;
    }
}

/// Put the live books back into a view whose book maps are empty. `only`
/// restricts it to the markets a single lot reads, which is what keeps a
/// per-event check from copying every ladder the engine holds.
pub(super) fn overlay(view: &mut EngineView, only: Option<&[&str]>) {
    let books: Vec<(String, Arc<LiveBook>)> = match LIVE.lock() {
        Ok(g) => match only {
            Some(ms) => ms
                .iter()
                .filter_map(|m| g.get(*m).map(|b| (m.to_string(), b.clone())))
                .collect(),
            None => g.iter().map(|(m, b)| (m.clone(), b.clone())).collect(),
        },
        Err(_) => return,
    };
    for (m, b) in books {
        let (bid, ask, bids, asks) = match b.venue {
            Venue::PolymarketUs => (
                &mut view.pm_bid,
                &mut view.pm_ask,
                &mut view.pm_bid_depth,
                &mut view.pm_ask_depth,
            ),
            Venue::Kalshi => (
                &mut view.k_bid,
                &mut view.k_ask,
                &mut view.k_bid_depth,
                &mut view.k_ask_depth,
            ),
            _ => continue,
        };
        if let Some(p) = &b.bid {
            bid.insert(m.clone(), p.clone());
        }
        if let Some(p) = &b.ask {
            ask.insert(m.clone(), p.clone());
        }
        if let Some(l) = &b.bids {
            bids.insert(m.clone(), l.clone());
        }
        if let Some(l) = &b.asks {
            asks.insert(m, l.clone());
        }
    }
}

/// The engine applied a book event. `None` means the book may not be priced
/// from (crossed, or gone), which removes the market exactly as the tick
/// publish would by leaving it out.
///
/// Called from the engine's feed loop on every book event while the view is
/// being published and the feed is trusted, so it does one clone of the two
/// ladders outside the lock and a pointer swap inside it.
pub fn book_changed(venue: Venue, market: &str, book: Option<(&[Level], &[Level])>) {
    if !matches!(venue, Venue::Kalshi | Venue::PolymarketUs) {
        return;
    }
    let entry = book.map(|(bids, asks)| {
        Arc::new(LiveBook {
            venue,
            bid: bids.first().map(|l| l.price.clone()),
            ask: asks.first().map(|l| l.price.clone()),
            bids: Some(bids.to_vec()),
            asks: Some(asks.to_vec()),
        })
    });
    if let Ok(mut g) = LIVE.lock() {
        match entry {
            Some(e) => {
                g.insert(market.to_owned(), e);
            }
            None => {
                g.remove(market);
            }
        }
    }
    if WATCHED.read().is_ok_and(|w| w.contains(market)) {
        mark(market, None);
    }
}

/// The feed can no longer be trusted, or the engine was killed: no book in the
/// exit path may be priced from until events rebuild it. Every resting exit
/// then fails its keep-check on its next look and is pulled.
pub fn clear_live_books() {
    if let Ok(mut g) = LIVE.lock() {
        g.clear();
    }
    let watched: Vec<String> = WATCHED.read().map(|w| w.iter().cloned().collect()).unwrap_or_default();
    for m in watched {
        mark(&m, None);
    }
}

/// A fill was reported on an order this process placed outside the engine.
/// Unconditional, unlike book wakes: fills are rare and a missed one is a
/// naked leg waiting for the next pass.
pub fn wake_fill(market: &str, venue_order_id: &str) {
    mark(market, Some(venue_order_id));
}

pub(super) fn mark(market: &str, filled: Option<&str>) {
    if let Ok(mut g) = DIRTY.lock() {
        let ids = g.entry(market.to_owned()).or_default();
        if let Some(id) = filled {
            ids.insert(id.to_owned());
        }
    }
    notify().notify_one();
}

pub(super) fn set_watched(markets: BTreeSet<String>) {
    if let Ok(mut g) = WATCHED.write() {
        *g = markets;
    }
}

/// The markets touched since the last call, waiting until there is one.
pub(super) async fn dirty() -> BTreeMap<String, BTreeSet<String>> {
    loop {
        let d = DIRTY.lock().map(|mut g| std::mem::take(&mut *g)).unwrap_or_default();
        if !d.is_empty() {
            return d;
        }
        notify().notified().await;
    }
}

#[cfg(test)]
pub(super) fn reset() {
    if let Ok(mut g) = LIVE.lock() {
        g.clear();
    }
    if let Ok(mut g) = DIRTY.lock() {
        g.clear();
    }
    set_watched(BTreeSet::new());
}

// ------------------------------------------------------------------ blackouts ---

/// No exit may rest on a family from `from` on, until `until` when the row has
/// one. A scheduled announcement moves both venues at the same instant, so no
/// book event can pull a resting exit before the winning side lifts it at its
/// pre-announcement price.
#[derive(serde::Deserialize)]
struct Blackout {
    family: String,
    /// UTC, `YYYY-MM-DDTHH:MM:SSZ`.
    from: String,
    /// UTC, same format, exclusive. A row without one never ends, which fits
    /// the announcement that decides a family. A family decided over several
    /// reveals — a weekly chart, nominations before a ceremony — takes one
    /// bounded row per reveal and trades between them.
    #[serde(default)]
    until: Option<String>,
    #[serde(default)]
    why: String,
    /// The window also stops ENTRIES (`crate::engine`'s entry blackout): from
    /// `from` until `until`, no entry quote rests and no take-take fires on the
    /// family.
    /// Exits read every row whatever this says.
    #[serde(default)]
    entries: bool,
}

/// Parsed windows `(family, from_epoch_s, until_epoch_s, why)`; a row with no
/// `until` ends at infinity.
type Window = (String, f64, f64, String);
type Windows = Vec<Window>;

/// Whether `w` holds `rel_id` at `now`. The one predicate both readers use, so
/// the exit side and the entry side cannot disagree about when a window is open.
pub fn window_holds(w: &Window, rel_id: &str, now: f64) -> bool {
    let (family, from, until, _) = w;
    now >= *from && now < *until && rel_id.contains(family.as_str())
}

/// A pair `arb-roll` added that no open-ended row covers. Its row in the
/// roller's file is the only thing that stops it quoting through its own
/// reveal, so without one (the file is missing, or the pair was put in the
/// registry by hand) it must be treated as blacked out.
pub fn uncovered_roll(rows: &[Window], rel_id: &str) -> bool {
    arb_core::resolve::is_rolled(rel_id)
        && !rows.iter().any(|(family, _, until, _)| until.is_infinite() && rel_id.contains(family.as_str()))
}

pub const UNCOVERED_ROLL: &str =
    "a rolled pair with no cutoff row in config/exit-blackouts.roll.yaml (run arb-roll --write to rebuild it)";

/// `Ok` = the parsed windows; `Err` = a file that exists and cannot be
/// trusted, which blacks out EVERY exit until fixed.
static BLACKOUTS: Mutex<Result<Windows, String>> = Mutex::new(Ok(Vec::new()));

#[cfg(test)]
pub(super) fn parse_blackouts(text: &str) -> Result<Windows, String> {
    parse_rows(text, false)
}

/// Every row when `entries_only` is false; only the `entries: true` rows when
/// it is. One parser, so the two readers cannot disagree about what a valid
/// row is.
fn parse_rows(text: &str, entries_only: bool) -> Result<Windows, String> {
    if text.trim().is_empty() {
        return Ok(Vec::new());
    }
    let rows: Vec<Blackout> = serde_yaml::from_str(text).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for b in rows {
        if b.family.is_empty() {
            return Err("a blackout with an empty family would match every relationship".into());
        }
        let from = crate::taketake::parse_iso8601_z(&b.from)
            .ok_or_else(|| format!("{}: `from` must be YYYY-MM-DDTHH:MM:SSZ, got {:?}", b.family, b.from))?;
        let until = match &b.until {
            None => f64::INFINITY,
            Some(u) => crate::taketake::parse_iso8601_z(u)
                .ok_or_else(|| format!("{}: `until` must be YYYY-MM-DDTHH:MM:SSZ, got {u:?}", b.family))?,
        };
        if until <= from {
            return Err(format!("{}: `until` {:?} is not after `from` {:?}", b.family, b.until, b.from));
        }
        if b.entries || !entries_only {
            out.push((b.family, from, until, b.why));
        }
    }
    Ok(out)
}

/// The rows of the hand-written file at `path` and of the roller's file beside
/// it (`arb_core::roll::blackouts_path`). Either one missing is "none"; either
/// one that exists and cannot be read or parsed is `Err` for both.
fn read_rows(path: &str, entries_only: bool) -> Result<Windows, String> {
    let mut out = Vec::new();
    for p in [path.to_string(), arb_core::roll::blackouts_path(path)] {
        match std::fs::read_to_string(&p) {
            Ok(text) => out.extend(parse_rows(&text, entries_only).map_err(|e| format!("{p}: {e}"))?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("{p}: {e}")),
        }
    }
    Ok(out)
}

/// The `entries: true` windows in `path` and the roller's file, for the
/// engine's entry blackout. Read fresh on every call. `Err` is a file that
/// exists and cannot be read or parsed, which the caller must treat as every
/// entry blacked out — the same fail-closed rule the exit side applies.
pub fn read_entry_blackouts(path: &str) -> Result<Windows, String> {
    read_rows(path, true)
}

/// Re-read the blackout files. Missing is "none"; unreadable or unparseable
/// fails closed.
pub(super) fn load_blackouts(path: &str) {
    let parsed = read_rows(path, false);
    if let Ok(mut g) = BLACKOUTS.lock() {
        *g = parsed;
    }
}

#[cfg(test)]
pub(super) fn set_blackouts(rows: Result<Windows, String>) {
    if let Ok(mut g) = BLACKOUTS.lock() {
        *g = rows;
    }
}

/// Why no exit may rest on `rel_id` at `now`, if one may not.
pub(super) fn blackout(rel_id: &str, now: f64) -> Option<String> {
    let g = BLACKOUTS.lock().ok()?;
    match &*g {
        Err(e) => Some(format!("the exit blackout file is damaged ({e}) — no exit rests until it is fixed")),
        Ok(rows) => rows
            .iter()
            .find(|w| window_holds(w, rel_id, now))
            .map(|(family, _, _, why)| format!("exit blackout on `{family}`: {why}"))
            .or_else(|| uncovered_roll(rows, rel_id).then(|| format!("exit blackout: {UNCOVERED_ROLL}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lv(p: &str) -> Level {
        Level { price: p.into(), size: "10".into() }
    }

    #[test]
    fn blackouts_parse_strictly_and_fail_closed() {
        let rows = parse_blackouts(
            "- family: tsla-q3-deliv\n  from: 2026-10-01T04:00:00Z\n  why: deliveries report\n",
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, 1_790_827_200.0);
        assert!(parse_blackouts("- family: x\n  from: 2026-10-01\n").is_err());
        assert!(parse_blackouts("- family: ''\n  from: 2026-10-01T04:00:00Z\n").is_err());
        assert!(parse_blackouts("").unwrap().is_empty());
    }

    /// The file this binary ships with must parse: a typo in it blacks out
    /// every exit in the book.
    #[test]
    fn the_shipped_blackout_file_parses() {
        let text = include_str!("../../../../../config/exit-blackouts.yaml");
        let rows = parse_blackouts(text).unwrap();
        // Kalshi stops trading these minutes before the 08:30 ET print and PM-US
        // trades on past it, so they must never be quoted into it.
        let entries = parse_rows(text, true).unwrap();
        for family in ["cpi-26dec", "wages-26dec", "gdp-26q4"] {
            assert!(entries.iter().any(|(f, _, _, _)| f == family), "{family} must black out entries");
            assert!(rows.iter().any(|(f, _, _, _)| f == family), "{family} must black out exits too");
        }
        // 00:00 ET on the day: EST in January, EDT from 2027-03-14.
        let from = |family: &str| rows.iter().find(|(f, _, _, _)| f == family).unwrap().1;
        assert_eq!(from("cpi-26dec"), 1_799_816_400.0, "2027-01-13T05:00:00Z");
        assert_eq!(from("fedmtg-27apr"), 1_808_884_800.0, "2027-04-28T04:00:00Z");
        // A bounded row covers a reveal that does not decide its family, so
        // some later open row must cover the reveal that does: without one the
        // family trades straight through its own resolution. A row on a whole
        // rolled stem (`gasd-`) is exempt: each instance's deciding cutoff is
        // in the roller's file, and a rolled pair without one takes no entries.
        let whole_stem = |f: &str| arb_core::roll::STEMS.iter().any(|s| f.strip_suffix('-') == Some(*s));
        for (f, _, until, _) in rows.iter().filter(|r| r.2.is_finite() && !whole_stem(&r.0)) {
            assert!(
                rows.iter().any(|(g, from, end, _)| end.is_infinite() && f.contains(g.as_str()) && from >= until),
                "`{f}` has a bounded row and no open row after it"
            );
        }
    }

    /// `entries` is opt-in per row and changes nothing about exits: a row
    /// without it still holds every exit, and only rows with it stop entries.
    #[test]
    fn entry_windows_are_the_opted_in_rows_and_exits_still_read_every_row() {
        let text = "- family: a\n  from: 2026-10-01T04:00:00Z\n\
                    - family: b\n  from: 2026-10-02T04:00:00Z\n  entries: true\n  why: print\n";
        let all = parse_blackouts(text).unwrap();
        assert_eq!(all.iter().map(|(f, _, _, _)| f.as_str()).collect::<Vec<_>>(), ["a", "b"]);
        let entries = parse_rows(text, true).unwrap();
        assert_eq!(entries, [("b".to_string(), 1_790_913_600.0, f64::INFINITY, "print".to_string())]);
        // A bad row anywhere damages both readers, never just one.
        let bad = format!("{text}- family: c\n  from: tomorrow\n");
        assert!(parse_rows(&bad, true).is_err() && parse_blackouts(&bad).is_err());
    }

    #[test]
    fn a_missing_entry_file_is_none_and_an_unreadable_one_fails_closed() {
        let dir = std::env::temp_dir().join(format!("entry-blackouts-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("exit-blackouts.yaml");
        let _ = std::fs::remove_file(&p);
        assert_eq!(read_entry_blackouts(p.to_str().unwrap()), Ok(Vec::new()));
        std::fs::write(&p, "- family: [not a string]\n").unwrap();
        assert!(read_entry_blackouts(p.to_str().unwrap()).is_err());
        // A directory exists and cannot be read as text: not "missing".
        assert!(read_entry_blackouts(dir.to_str().unwrap()).is_err());
    }

    /// The roller's rows hold beside the hand-written ones, its file may be
    /// missing, and a damaged one fails closed like the other.
    #[test]
    fn the_rollers_file_is_read_beside_the_hand_written_one() {
        let dir = std::env::temp_dir().join(format!("roll-blackouts-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (hand, roll) = (dir.join("exit-blackouts.yaml"), dir.join("exit-blackouts.roll.yaml"));
        let path = hand.to_str().unwrap();
        let _ = std::fs::remove_file(&roll);
        std::fs::write(&hand, "- family: tsla-q3\n  from: 2026-10-01T04:00:00Z\n  entries: true\n").unwrap();
        assert_eq!(read_entry_blackouts(path).unwrap().len(), 1);

        std::fs::write(&roll, "- family: \"-gasw-26dec28-\"\n  from: 2026-12-27T05:00:00Z\n  entries: true\n").unwrap();
        let rows = read_entry_blackouts(path).unwrap();
        assert_eq!(rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(), ["tsla-q3", "-gasw-26dec28-"]);
        assert!(window_holds(&rows[1], "xvus-gasw-26dec28-gt3p34", rows[1].1));
        assert!(!window_holds(&rows[1], "xvus-njgasw-26dec28-gt3p32", rows[1].1), "another stem");

        // The file as `arb-roll` writes it: its own test pins this fixture to
        // its output, so the two programs cannot drift apart on the format.
        std::fs::write(&roll, include_str!("../../../arb-roll/fixtures/exit-blackouts.roll.yaml")).unwrap();
        let rows = read_entry_blackouts(path).unwrap();
        assert_eq!(rows.len(), 11, "the hand-written row and the roller's ten");
        let at = |iso: &str| crate::taketake::parse_iso8601_z(iso).unwrap();
        let held = |id: &str, iso: &str| rows.iter().any(|r| window_holds(r, id, at(iso)));
        assert!(!held("xvus-gasw-26dec21-gt3p34", "2026-12-20T04:59:59Z"));
        assert!(held("xvus-gasw-26dec21-gt3p34", "2026-12-20T05:00:00Z"));
        assert!(held("xvus-njgasw-26dec21-gt3p32", "2026-12-20T05:00:00Z"));
        assert!(!held("xvus-gasw-26dec28-gt3p34", "2026-12-21T00:00:00Z"), "next week's instance is its own row");
        // Hormuz: the Tuesday a week before, then open again until the cutoff.
        assert!(held("xvus-hormuz-26dec29-pk-ge9", "2026-12-22T12:00:00Z"));
        assert!(!held("xvus-hormuz-26dec29-pk-ge9", "2026-12-23T05:00:00Z"));
        assert!(held("xvus-hormuz-26dec29-pk-ge9", "2027-06-01T00:00:00Z"), "the cutoff never lifts");
        assert_eq!(read_rows(path, false).unwrap().len(), 11, "exits read the same rows");
        // A rolled pair is covered by its instance's open row and by nothing else.
        assert!(!uncovered_roll(&rows, "xvus-gasw-26dec21-gt3p34"));
        assert!(uncovered_roll(&rows, "xvus-gasw-26dec28-gt3p34"), "next week's instance has no row yet");
        assert!(uncovered_roll(&rows[..1], "xvus-hormuz-26dec29-pk-ge9"), "the hand-written file alone");
        let bounded: Vec<Window> = rows.iter().filter(|r| r.2.is_finite()).cloned().collect();
        assert!(uncovered_roll(&bounded, "xvus-hormuz-26dec29-pk-ge9"), "a bounded window is not a cutoff");
        assert!(!uncovered_roll(&[], "xvus-hormuz-26dec27-pk-ge9"), "a hand-added pair needs no roller row");
        assert!(!uncovered_roll(&[], "xvus-tsla-q3-deliv-q3-above-480k"));
        std::fs::write(&roll, "# nothing rolled\n[]\n").unwrap();
        assert_eq!(read_entry_blackouts(path).unwrap().len(), 1);
        std::fs::write(&roll, "- family: \"-gasw-26dec28-\"\n  from: 2026-12-27T05:00:00Z\n  entries: true\n").unwrap();

        std::fs::remove_file(&hand).unwrap();
        assert_eq!(read_entry_blackouts(path).unwrap().len(), 1, "the roller's file alone");
        std::fs::write(&roll, "- family: x\n  from: tomorrow\n").unwrap();
        assert!(read_entry_blackouts(path).is_err());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_blackout_starts_at_its_instant_and_a_damaged_file_blacks_out_everything() {
        let _g = super::super::test_serial();
        set_blackouts(Ok(vec![("tsla-q3".into(), 100.0, f64::INFINITY, "report".into())]));
        assert!(blackout("xvus-tsla-q3-deliv-q3-above-480k", 99.0).is_none());
        assert!(blackout("xvus-tsla-q3-deliv-q3-above-480k", 100.0).is_some());
        assert!(blackout("xvus-nobel-peace-26-unrwa", 100.0).is_none());
        // A rolled pair with no cutoff row rests no exit, whatever the clock says.
        assert!(blackout("xvus-gasw-26dec28-gt3p34", 0.0).unwrap().contains("no cutoff row"));
        set_blackouts(Ok(vec![("-gasw-26dec28-".into(), 500.0, f64::INFINITY, "AAA".into())]));
        assert!(blackout("xvus-gasw-26dec28-gt3p34", 0.0).is_none());
        assert!(blackout("xvus-gasw-26dec28-gt3p34", 500.0).unwrap().contains("AAA"));
        set_blackouts(Err("bad yaml".into()));
        assert!(blackout("xvus-nobel-peace-26-unrwa", 0.0).is_some());
        set_blackouts(Ok(Vec::new()));
    }

    /// A bounded window holds from `from` up to, not including, `until`; both
    /// readers see the same bound; a window that closes before it opens, or an
    /// `until` that does not parse, damages the file like any other bad row.
    #[test]
    fn a_bounded_window_holds_between_from_and_until() {
        let _g = super::super::test_serial();
        let text = "- family: bbalbum-26\n  from: 2026-11-08T05:00:00Z\n  until: 2026-11-11T05:00:00Z\n  \
                    entries: true\n  why: chart\n";
        let rows = parse_blackouts(text).unwrap();
        let (from, until) = (rows[0].1, rows[0].2);
        assert_eq!(until - from, 3.0 * 86_400.0);
        assert_eq!(parse_rows(text, true).unwrap(), rows, "the entry reader sees the same bound");
        let id = "xvus-bbalbum-26-taylorswift";
        assert!(!window_holds(&rows[0], id, from - 1.0));
        assert!(window_holds(&rows[0], id, from));
        assert!(window_holds(&rows[0], id, until - 1.0));
        assert!(!window_holds(&rows[0], id, until));
        set_blackouts(Ok(rows));
        assert!(blackout(id, from).is_some());
        assert!(blackout(id, until).is_none(), "exits rest again once the window closes");
        set_blackouts(Ok(Vec::new()));
        let row = |until: &str| format!("- family: x\n  from: 2026-11-08T05:00:00Z\n  until: {until}\n");
        assert!(parse_blackouts(&row("2026-11-08T05:00:00Z")).is_err(), "an empty window");
        assert!(parse_blackouts(&row("2026-11-07T05:00:00Z")).is_err(), "a backwards window");
        assert!(parse_blackouts(&row("2026-11-11")).is_err(), "an `until` without a time");
    }

    #[test]
    fn a_book_event_replaces_one_market_and_wakes_only_watched_markets() {
        let _g = super::super::test_serial();
        reset_view();
        publish_view(EngineView {
            apr_bar: 1.0,
            global_cap_usd: 100.0,
            pm_ask: BTreeMap::from([("pm".to_string(), "0.40".to_string())]),
            k_bid: BTreeMap::from([("K".to_string(), "0.55".to_string())]),
            ..Default::default()
        });
        let v = engine_view().unwrap();
        assert_eq!(v.pm_ask["pm"], "0.40");
        assert_eq!(v.k_bid["K"], "0.55");
        set_watched(BTreeSet::from(["K".to_string()]));
        book_changed(Venue::Kalshi, "K", Some((&[lv("0.61")], &[lv("0.62")])));
        book_changed(Venue::PolymarketUs, "pm", Some((&[lv("0.39")], &[lv("0.41")])));
        let v = engine_view().unwrap();
        assert_eq!(v.k_bid["K"], "0.61");
        assert_eq!(v.k_ask["K"], "0.62");
        assert_eq!(v.pm_ask["pm"], "0.41");
        let d = DIRTY.lock().map(|mut g| std::mem::take(&mut *g)).unwrap();
        assert_eq!(d, BTreeMap::from([("K".to_string(), BTreeSet::new())]));
        // A crossed book leaves the view; a cleared feed leaves nothing.
        book_changed(Venue::Kalshi, "K", None);
        assert!(!engine_view().unwrap().k_bid.contains_key("K"));
        clear_live_books();
        assert!(engine_view().unwrap().pm_ask.is_empty());
        wake_fill("pm", "CT1");
        let d = DIRTY.lock().map(|mut g| std::mem::take(&mut *g)).unwrap();
        assert_eq!(d.get("pm"), Some(&BTreeSet::from(["CT1".to_string()])));
        reset_view();
    }

    #[test]
    fn a_scoped_view_carries_only_the_markets_asked_for() {
        let _g = super::super::test_serial();
        reset_view();
        publish_view(EngineView { apr_bar: 1.0, global_cap_usd: 100.0, ..Default::default() });
        book_changed(Venue::Kalshi, "K", Some((&[lv("0.61")], &[lv("0.62")])));
        book_changed(Venue::Kalshi, "K2", Some((&[lv("0.11")], &[lv("0.12")])));
        let v = engine_view_of(&["K"]).unwrap();
        assert_eq!(v.k_bid.len(), 1);
        assert_eq!(v.k_bid["K"], "0.61");
        reset_view();
    }
}
