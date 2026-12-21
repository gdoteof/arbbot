//! Moving settled pairs out of the registry.
//!
//! The recorder subscribes every market the registry names and the trader
//! carries every pair, and nothing else ever takes one out. A pair moves to
//! the archive beside the registry (`config/registry-settled.yaml`, which
//! `arb-exitability` still reads) once it can never trade again:
//!
//!   * it has legs, and every one is on Kalshi or PM-US (no other venue is
//!     asked here);
//!   * the ledger holds no open lot for it;
//!   * every Kalshi leg is `finalized` (paid), or Kalshi no longer lists it;
//!   * every PM-US leg is resolved.
//!
//! Entries move as text, so every entry that stays is byte for byte what it
//! was. Nothing here reads a clock, a file or a socket.

use std::collections::{BTreeSet, HashMap, HashSet};

pub const KALSHI: &str = "kalshi";
pub const PMUS: &str = "polymarket_us";
/// What [`crate::venues::Fetcher::kalshi_statuses`] reports for a ticker
/// Kalshi answers 404 for.
pub const UNLISTED: &str = "unlisted";

/// One registry pair: its id and the `(venue, market)` of each leg.
#[derive(Debug, Clone, PartialEq)]
pub struct Pair {
    pub id: String,
    pub legs: Vec<(String, String)>,
}

impl Pair {
    pub fn markets<'a>(&'a self, venue: &'a str) -> impl Iterator<Item = &'a str> {
        self.legs.iter().filter(move |(v, _)| v == venue).map(|(_, m)| m.as_str())
    }
}

/// The pairs worth asking the venues about: every leg on a venue this can
/// ask, and nothing open in the ledger. `open` is contracts per pair.
pub fn askable<'a>(pairs: &'a [Pair], open: &HashMap<String, f64>) -> Vec<&'a Pair> {
    pairs
        .iter()
        .filter(|p| !p.legs.is_empty() && p.legs.iter().all(|(v, _)| v == KALSHI || v == PMUS))
        .filter(|p| !open.contains_key(&p.id))
        .collect()
}

/// Of `pairs`, those whose every Kalshi leg has paid or is gone. A ticker
/// with no status was not answered for, and counts as live.
pub fn kalshi_done<'a>(pairs: Vec<&'a Pair>, status: &HashMap<String, String>) -> Vec<&'a Pair> {
    let done = |t: &str| matches!(status.get(t).map(String::as_str), Some("finalized" | UNLISTED));
    pairs.into_iter().filter(|p| p.markets(KALSHI).all(done)).collect()
}

/// Of `pairs`, the ids of those whose every PM-US leg is in `resolved`.
pub fn settled(pairs: Vec<&Pair>, resolved: &HashSet<String>) -> BTreeSet<String> {
    pairs.into_iter().filter(|p| p.markets(PMUS).all(|m| resolved.contains(m))).map(|p| p.id.clone()).collect()
}

/// The text before the first entry, and every entry as `(id, its text)`.
fn split(text: &str) -> (&str, Vec<(String, &str)>) {
    let mut starts = Vec::new();
    let mut at = 0;
    for line in text.split_inclusive('\n') {
        if line.starts_with("- id:") {
            starts.push(at);
        }
        at += line.len();
    }
    let header = &text[..starts.first().copied().unwrap_or(text.len())];
    let blocks = starts
        .iter()
        .enumerate()
        .map(|(i, &start)| {
            let block = &text[start..starts.get(i + 1).copied().unwrap_or(text.len())];
            let id = block.lines().next().unwrap_or("")["- id:".len()..].trim();
            (id.trim_matches(|c| c == '\'' || c == '"').to_string(), block)
        })
        .collect();
    (header, blocks)
}

#[derive(Debug, PartialEq)]
pub struct Moved {
    /// The registry without the settled entries.
    pub registry: String,
    /// The archive with them on its end.
    pub archive: String,
    /// What left the registry, in the registry's order.
    pub ids: Vec<String>,
}

/// `registry` and `archive` with the `settled` entries moved from one to the
/// other. `ids` is what a YAML reader finds in the registry, in order: the
/// text is cut on `- id:` lines, and a cut that does not land on exactly
/// those entries is refused. An entry the archive already holds word for
/// word (a move that was written and then put back) leaves the registry and
/// is not archived a second time; one it holds with other text is refused,
/// because dropping it would lose the registry's version.
pub fn moved(registry: &str, ids: &[String], archive: &str, settled: &BTreeSet<String>) -> Result<Moved, String> {
    let (header, blocks) = split(registry);
    if header.trim() != "relationships:" {
        return Err(format!("the registry starts with {:?}, not `relationships:`", header.trim()));
    }
    if blocks.len() != ids.len() || blocks.iter().zip(ids).any(|((id, _), parsed)| id != parsed) {
        return Err("the registry's `- id:` lines are not its entries in order".into());
    }
    let archive = if archive.trim().is_empty() { "relationships:\n" } else { archive };
    let (archive_header, archived) = split(archive);
    if archive_header.trim() != "relationships:" {
        return Err(format!("the archive starts with {:?}, not `relationships:`", archive_header.trim()));
    }
    let mut held: HashMap<&str, &str> = HashMap::new();
    for (id, block) in &archived {
        if held.insert(id, block).is_some() {
            return Err(format!("{id} is in the archive twice"));
        }
    }
    let mut out = Moved { registry: header.to_string(), archive: archive.to_string(), ids: Vec::new() };
    for (id, block) in &blocks {
        if !settled.contains(id) {
            out.registry.push_str(block);
            continue;
        }
        match held.get(id.as_str()) {
            None => {
                if !out.archive.ends_with('\n') {
                    out.archive.push('\n');
                }
                out.archive.push_str(block);
            }
            Some(old) if old.trim_end() == block.trim_end() => {}
            Some(_) => return Err(format!("{id} is in the archive already, and not with the registry's text")),
        }
        out.ids.push(id.clone());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(id: &str, legs: &[(&str, &str)]) -> Pair {
        Pair { id: id.into(), legs: legs.iter().map(|(v, m)| (v.to_string(), m.to_string())).collect() }
    }

    fn status(of: &[(&str, &str)]) -> HashMap<String, String> {
        of.iter().map(|(t, s)| (t.to_string(), s.to_string())).collect()
    }

    #[test]
    fn a_pair_moves_only_when_every_leg_has_paid_and_nothing_is_open() {
        let pairs = [
            pair("both-paid", &[(KALSHI, "K1"), (PMUS, "p1")]),
            pair("kalshi-live", &[(KALSHI, "K2"), (PMUS, "p2")]),
            pair("kalshi-determined", &[(KALSHI, "K3"), (PMUS, "p3")]),
            pair("pmus-live", &[(KALSHI, "K4"), (PMUS, "p4")]),
            pair("open-lot", &[(KALSHI, "K5"), (PMUS, "p5")]),
            pair("other-venue", &[(KALSHI, "K6"), ("polymarket", "0xabc")]),
            pair("no-legs", &[]),
            pair("kalshi-gone", &[(KALSHI, "K7"), (PMUS, "p7")]),
            pair("kalshi-unanswered", &[(KALSHI, "K8"), (PMUS, "p8")]),
            pair("kalshi-only", &[(KALSHI, "K9"), (KALSHI, "K1")]),
            pair("one-leg-live", &[(KALSHI, "K1"), (KALSHI, "K2"), (PMUS, "p1")]),
        ];
        let open = HashMap::from([("open-lot".to_string(), 3.0)]);
        let ask = askable(&pairs, &open);
        let asked: Vec<&str> = ask.iter().map(|p| p.id.as_str()).collect();
        assert!(!asked.contains(&"open-lot") && !asked.contains(&"other-venue") && !asked.contains(&"no-legs"), "{asked:?}");

        let k = status(&[
            ("K1", "finalized"),
            ("K2", "active"),
            ("K3", "determined"),
            ("K4", "finalized"),
            ("K6", "finalized"),
            ("K7", UNLISTED),
            ("K9", "finalized"),
        ]);
        let done = kalshi_done(ask, &k);
        let ids: Vec<&str> = done.iter().map(|p| p.id.as_str()).collect();
        assert_eq!(ids, ["both-paid", "pmus-live", "kalshi-gone", "kalshi-only"]);

        let resolved: HashSet<String> = ["p1", "p2", "p3", "p7", "p8"].iter().map(|s| s.to_string()).collect();
        let want: BTreeSet<String> = ["both-paid", "kalshi-gone", "kalshi-only"].iter().map(|s| s.to_string()).collect();
        assert_eq!(settled(done, &resolved), want);
    }

    const REGISTRY: &str = "relationships:\n\
        - id: xvus-a\n  legs: []\n  caveats:\n  - 'one'\n\
        - id: 'xvus-gasd-26dec22-gt3p30'\n  legs: []\n  roll:\n    stop: 5\n    why: w\n\
        - id: \"xvus-c\"\n  legs: []\n\
        - id: xvus-d\n  note: |\n    - id: not-an-entry\n  legs: []";

    fn ids(of: &[&str]) -> Vec<String> {
        of.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn settled_entries_move_as_text_and_the_rest_is_untouched() {
        let all = ids(&["xvus-a", "xvus-gasd-26dec22-gt3p30", "xvus-c", "xvus-d"]);
        let go: BTreeSet<String> = ids(&["xvus-gasd-26dec22-gt3p30", "xvus-d"]).into_iter().collect();
        let m = moved(REGISTRY, &all, "relationships:\n- id: old\n  legs: []\n", &go).unwrap();
        assert_eq!(m.ids, ids(&["xvus-gasd-26dec22-gt3p30", "xvus-d"]));
        assert_eq!(m.registry, "relationships:\n- id: xvus-a\n  legs: []\n  caveats:\n  - 'one'\n- id: \"xvus-c\"\n  legs: []\n");
        assert_eq!(
            m.archive,
            "relationships:\n- id: old\n  legs: []\n\
             - id: 'xvus-gasd-26dec22-gt3p30'\n  legs: []\n  roll:\n    stop: 5\n    why: w\n\
             - id: xvus-d\n  note: |\n    - id: not-an-entry\n  legs: []"
        );

        // Nothing settled: both files come back as they were.
        let none = moved(REGISTRY, &all, "", &BTreeSet::new()).unwrap();
        assert_eq!((none.registry.as_str(), none.archive.as_str(), none.ids.len()), (REGISTRY, "relationships:\n", 0));

        // The archive's last entry had no line end: the next one starts on its own line.
        let again = moved(REGISTRY, &all, &m.archive, &ids(&["xvus-a"]).into_iter().collect()).unwrap();
        assert!(again.archive.ends_with("  legs: []\n- id: xvus-a\n  legs: []\n  caveats:\n  - 'one'\n"), "{}", again.archive);
    }

    /// The text is cut where the YAML reader starts an entry, on the fixture
    /// every test here cuts.
    #[test]
    fn the_cut_and_the_yaml_reader_find_the_same_entries() {
        let read = crate::registry_io::parse(REGISTRY).unwrap();
        let all: Vec<String> = read.pairs.iter().map(|p| p.id.clone()).collect();
        assert_eq!(all, ids(&["xvus-a", "xvus-gasd-26dec22-gt3p30", "xvus-c", "xvus-d"]));
        assert_eq!(split(REGISTRY).1.into_iter().map(|(id, _)| id).collect::<Vec<_>>(), all);
        // Every entry out and back in is the file again.
        let m = moved(REGISTRY, &all, "", &all.iter().cloned().collect()).unwrap();
        assert_eq!((m.registry.as_str(), m.archive.as_str()), ("relationships:\n", REGISTRY));
        assert_eq!(crate::registry_io::parse(&m.archive).unwrap().pairs, read.pairs);
    }

    #[test]
    fn an_entry_already_archived_leaves_the_registry_and_is_not_archived_twice() {
        let all = ids(&["xvus-a", "xvus-gasd-26dec22-gt3p30", "xvus-c", "xvus-d"]);
        let go: BTreeSet<String> = ids(&["xvus-a", "xvus-c"]).into_iter().collect();
        // What a move leaves when it is written and the registry then put back.
        let archive = "relationships:\n- id: \"xvus-c\"\n  legs: []\n";
        let m = moved(REGISTRY, &all, archive, &go).unwrap();
        assert_eq!(m.ids, ids(&["xvus-a", "xvus-c"]));
        assert_eq!(m.archive, "relationships:\n- id: \"xvus-c\"\n  legs: []\n- id: xvus-a\n  legs: []\n  caveats:\n  - 'one'\n");
        assert!(!m.registry.contains("xvus-a") && !m.registry.contains("xvus-c"));

        // The registry's entry was edited since (or the id was used again):
        // dropping it would leave that text in neither file.
        let edited = "relationships:\n- id: \"xvus-c\"\n  legs: []\n  verdict: rejected\n";
        assert!(moved(REGISTRY, &all, edited, &go).unwrap_err().contains("xvus-c is in the archive already"));
        // An archive that holds an id twice is not added to.
        let twice = "relationships:\n- id: old\n  legs: []\n- id: old\n  legs: []\n";
        assert!(moved(REGISTRY, &all, twice, &go).unwrap_err().contains("old is in the archive twice"));
    }

    #[test]
    fn a_cut_that_does_not_land_on_the_entries_is_refused() {
        let go: BTreeSet<String> = ids(&["xvus-a"]).into_iter().collect();
        // A reader that finds three entries where the text has four.
        assert!(moved(REGISTRY, &ids(&["xvus-a", "xvus-c", "xvus-d"]), "", &go).unwrap_err().contains("in order"));
        // The same entries in another order.
        let swapped = ids(&["xvus-gasd-26dec22-gt3p30", "xvus-a", "xvus-c", "xvus-d"]);
        assert!(moved(REGISTRY, &swapped, "", &go).unwrap_err().contains("in order"));
        let all = ids(&["xvus-a", "xvus-gasd-26dec22-gt3p30", "xvus-c", "xvus-d"]);
        assert!(moved(&REGISTRY.replace("relationships:", "pairs:"), &all, "", &go).unwrap_err().contains("starts with"));
        assert!(moved(REGISTRY, &all, "settled:\n- id: x\n", &go).unwrap_err().contains("archive starts with"));

        // A line that starts like an entry and is the middle of a quoted
        // string: the YAML reader finds two entries and the text three.
        let decoy = "relationships:\n- id: xvus-a\n  legs: []\n  note: \"one\n- id: decoy\n  two\"\n- id: xvus-b\n  legs: []\n";
        let read: Vec<String> = crate::registry_io::parse(decoy).unwrap().pairs.into_iter().map(|p| p.id).collect();
        assert_eq!(read, ids(&["xvus-a", "xvus-b"]));
        assert!(moved(decoy, &read, "", &go).unwrap_err().contains("in order"));
    }
}
