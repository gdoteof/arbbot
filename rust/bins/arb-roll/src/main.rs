//! arb-roll — add the new instances of the recurring market families, and
//! take the settled pairs out.
//!
//!   arb-roll [--write] [--registry config/registry.yaml] [--rollers config/rollers.yaml]
//!            [--blackouts config/exit-blackouts.yaml] [--report FILE]
//!            [--archive config/registry-settled.yaml] [--ledger data/exec/trades.jsonl]
//!            [--keep-settled]
//!            [--creds ~/.arbbot-credentials] [--kalshi-key kalshi_recorder]
//!            [--listing FILE] [--save-listing FILE]
//!
//! A weekly gas, Hormuz, Netflix or Billboard market is the same contract as
//! last week's with another date in it. `config/rollers.yaml` holds, per
//! family, the rule text of both venues as somebody read it, with the date,
//! strike and name cut out. This reads what both venues list today and pairs
//! two markets only when BOTH texts are that template word for word and the
//! date, strike and name they fill in agree. Anything else is left out and
//! named: a venue that rewords a rule gets a person, not a guess.
//!
//! Reads only, unless `--write`: then it rewrites the roller's blackout file
//! (`config/exit-blackouts.roll.yaml`, every rolled pair's entry cutoffs) and
//! appends the new pairs to the registry, in that order, so no pair can be in
//! the registry without its cutoff. The engines read the registry at start;
//! `scripts/roll.sh` restarts them.
//!
//! A pair that has paid on both venues and holds no open lot can never trade
//! again ([`purge`]). Those are named on every run, and moved to `--archive`
//! in the same write that adds pairs: the restart that loads the new ones is
//! the one that drops the settled ones, and a run with nothing to add leaves
//! the registry as the engines read it. `--keep-settled` adds pairs and moves
//! none, for the day a move is what went wrong.

mod plan;
mod purge;
mod registry_io;
mod spec;
mod template;
mod time;
mod venues;

use std::collections::{BTreeSet, HashSet};
use std::process::exit;

use serde_json::json;

// The engine's own ledger module, compiled in rather than re-implemented:
// "no open lot" here has to mean what it means to the engine's caps.
#[allow(dead_code)]
#[path = "../../arb-trader/src/ledger.rs"]
mod ledger;

/// How many PM-US markets may go unanswered before the rest are left for the
/// next run.
const PMUS_UNREAD_MAX: usize = 3;

struct Args {
    write: bool,
    keep_settled: bool,
    registry: String,
    rollers: String,
    blackouts: String,
    report: Option<String>,
    archive: String,
    ledger: String,
    creds: String,
    kalshi_key: String,
    listing: Option<String>,
    save_listing: Option<String>,
}

fn args() -> Result<Args, String> {
    let home = std::env::var("HOME").unwrap_or_default();
    let mut a = Args {
        write: false,
        keep_settled: false,
        registry: "config/registry.yaml".into(),
        rollers: "config/rollers.yaml".into(),
        blackouts: "config/exit-blackouts.yaml".into(),
        report: None,
        archive: "config/registry-settled.yaml".into(),
        ledger: "data/exec/trades.jsonl".into(),
        creds: format!("{home}/.arbbot-credentials"),
        // The retired Python recorder's key: nothing live spends its budget.
        kalshi_key: "kalshi_recorder".into(),
        listing: None,
        save_listing: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--write" => a.write = true,
            "--keep-settled" => a.keep_settled = true,
            "--registry" => a.registry = value()?,
            "--rollers" => a.rollers = value()?,
            "--blackouts" => a.blackouts = value()?,
            "--report" => a.report = Some(value()?),
            "--archive" => a.archive = value()?,
            "--ledger" => a.ledger = value()?,
            "--creds" => a.creds = value()?,
            "--kalshi-key" => a.kalshi_key = value()?,
            "--listing" => a.listing = Some(value()?),
            "--save-listing" => a.save_listing = Some(value()?),
            other => return Err(format!("unknown argument {other}")),
        }
    }
    Ok(a)
}

/// The venues' pages for every family. A series or tag that cannot be fetched
/// is flagged and left out, and its families are skipped this run.
fn fetch(fetcher: &venues::Fetcher, families: &[spec::Family], flagged: &mut Vec<String>) -> venues::Pages {
    let mut pages = venues::Pages::default();
    let mut unread = BTreeSet::new();
    for f in families {
        if !pages.pmus.contains_key(&f.tag) && !unread.contains(&f.tag) {
            match fetcher.pmus(&f.tag) {
                Ok(p) => drop(pages.pmus.insert(f.tag.clone(), p)),
                Err(e) => {
                    flagged.push(format!("PM-US tag {} could not be fetched, so its families are skipped this run: {e}", f.tag));
                    unread.insert(f.tag.clone());
                }
            }
        }
        if unread.contains(&f.tag) {
            continue;
        }
        match fetcher.kalshi(&f.series) {
            Ok(p) => drop(pages.kalshi.insert(f.series.clone(), p)),
            Err(e) => flagged.push(format!("{} could not be fetched, so it is skipped this run: {e}", f.series)),
        }
    }
    pages
}

/// The ids of the pairs that can never trade again ([`purge`]): the ledger is
/// read and both venues are asked. A PM-US market that cannot be read counts
/// as live and is noted; anything else that fails is an error, and nothing
/// moves on a run that could not ask.
fn settled(a: &Args, fetcher: &venues::Fetcher, pairs: &[purge::Pair], notes: &mut Vec<String>) -> Result<BTreeSet<String>, String> {
    let open = ledger::open_exposure(ledger::read(&a.ledger)?);
    let ask = purge::askable(pairs, &open);
    let tickers: BTreeSet<&str> = ask.iter().flat_map(|p| p.markets(purge::KALSHI)).collect();
    let status = fetcher.kalshi_statuses(&tickers.into_iter().collect::<Vec<_>>())?;
    let done = purge::kalshi_done(ask, &status);
    let slugs: BTreeSet<&str> = done.iter().flat_map(|p| p.markets(purge::PMUS)).collect();
    let (mut resolved, mut unread) = (HashSet::new(), 0);
    for slug in slugs {
        // A PM-US that is not answering costs up to a minute a market, and
        // the new pairs are waiting behind this.
        if unread == PMUS_UNREAD_MAX {
            notes.push(format!("PM-US did not answer {unread} times; the markets not yet asked about wait for the next run"));
            break;
        }
        match fetcher.pmus_resolved(slug) {
            Ok(true) => drop(resolved.insert(slug.to_string())),
            Ok(false) => {}
            Err(e) => {
                unread += 1;
                notes.push(format!("{slug} could not be asked about, so its pair stays: {e}"));
            }
        }
    }
    Ok(purge::settled(done, &resolved))
}

/// The registry with the `settled` pairs cut out, and where they go. Checked
/// by reading both files back as they would be written: the pairs that stay
/// are the ones that were there, legs and cutoffs unchanged, and the archive
/// still reads and holds every pair that leaves.
fn cut(archive_path: &str, old: &registry_io::Loaded, settled: &BTreeSet<String>) -> Result<(registry_io::Loaded, purge::Moved), String> {
    let ids: Vec<String> = old.pairs.iter().map(|p| p.id.clone()).collect();
    let archive = match std::fs::read_to_string(archive_path) {
        Ok(text) => text,
        // No archive yet: the first settled pair starts it.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(format!("{archive_path}: {e}")),
    };
    let moved = purge::moved(&old.text, &ids, &archive, settled)?;
    let archived = registry_io::parse(&moved.archive).map_err(|e| format!("{archive_path} would not read back with them added: {e}"))?;
    if let Some(id) = moved.ids.iter().find(|id| !archived.held.ids.contains(*id)) {
        return Err(format!("{archive_path} would not hold {id}"));
    }
    let kept = registry_io::parse(&moved.registry).map_err(|e| format!("the registry without them would not read back: {e}"))?;
    let stays = |id: &str| !settled.contains(id);
    let same_pairs = kept.pairs.iter().eq(old.pairs.iter().filter(|p| stays(&p.id)));
    let same_rolls = kept.rolled.iter().eq(old.rolled.iter().filter(|(id, _)| stays(id)));
    if !same_pairs || !same_rolls || moved.ids.len() != settled.len() {
        return Err("the registry without them would not be the other pairs, unchanged".into());
    }
    Ok((kept, moved))
}

fn run() -> Result<(), String> {
    let a = args()?;
    let families = spec::load(&a.rollers)?;
    let n_families = families.len();
    let registry_text = std::fs::read_to_string(&a.registry).map_err(|e| format!("{}: {e}", a.registry))?;
    let old = registry_io::parse(&registry_text).map_err(|e| format!("{}: {e}", a.registry))?;

    let mut flagged = Vec::new();
    // A listing replayed from a file is planned offline: no venue is asked.
    let fetcher = match &a.listing {
        Some(_) => None,
        None => Some(venues::Fetcher::new(std::path::Path::new(&a.creds), &a.kalshi_key)?),
    };
    let pages = match (&a.listing, &fetcher) {
        (Some(path), _) => {
            let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
            serde_json::from_str(&text).map_err(|e| format!("{path}: {e}"))?
        }
        (None, Some(f)) => fetch(f, &families, &mut flagged),
        (None, None) => unreachable!("a run without a listing file has a fetcher"),
    };
    if let Some(path) = &a.save_listing {
        let text = serde_json::to_string(&pages).map_err(|e| e.to_string())?;
        std::fs::write(path, text).map_err(|e| format!("{path}: {e}"))?;
    }
    let (listing, unread) = venues::listing(&pages);
    for e in unread {
        flagged.push(format!("could not be read, so its families are skipped this run: {e}"));
    }
    let families: Vec<spec::Family> =
        families.into_iter().filter(|f| listing.kalshi.contains_key(&f.series) && listing.pmus.contains_key(&f.tag)).collect();
    for id in &old.blockless {
        flagged.push(format!(
            "{id} has a rolled id and no `roll` block, so no cutoff row can be written for it and the trader takes no entries on it"
        ));
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| e.to_string())?
        .as_secs() as i64;
    let stamp = time::fmt_z(now);
    let mut plan = plan::plan(&families, &listing, &old.held, now, &stamp[..10]);
    flagged.append(&mut plan.flagged);

    let mut settled_notes = Vec::new();
    let settled = match &fetcher {
        Some(f) if !a.keep_settled => settled(&a, f, &old.pairs, &mut settled_notes).unwrap_or_else(|e| {
            flagged.push(format!("settled pairs could not be worked out, so none moves this run: {e}"));
            BTreeSet::new()
        }),
        _ => BTreeSet::new(),
    };
    // Settled pairs leave in the write that adds pairs, and in no other. A
    // cut that cannot be made cleanly is flagged and the adds go ahead.
    let kept = if plan.add.is_empty() || settled.is_empty() {
        None
    } else {
        cut(&a.archive, &old, &settled).map_err(|e| flagged.push(format!("the settled pairs stay in the registry this run: {e}"))).ok()
    };
    let base = kept.as_ref().map_or(&old, |(kept, _)| kept);

    let rolled = base.rolled.iter().map(|(id, r)| (id.as_str(), r)).chain(plan.add.iter().map(|e| (e.id.as_str(), &e.roll)));
    let rows = plan::blackout_rows(rolled, now)?;
    let blackouts = plan::blackout_yaml(&rows);
    let blackouts_path = arb_core::roll::blackouts_path(&a.blackouts);
    let blackouts_changed = std::fs::read_to_string(&blackouts_path).ok().as_deref() != Some(blackouts.as_str());

    println!("arb-roll {stamp}{}", if a.write { "" } else { " (dry run: nothing is written)" });
    println!("{} of {n_families} families read; registry holds {} pairs, {} of them rolled", families.len(), old.held.ids.len(), old.rolled.len());
    println!("\nADD {} pair(s)", plan.add.len());
    for e in &plan.add {
        println!("  {}  {} = {}  entries stop {}", e.id, e.legs[0].market_id, e.legs[1].market_id, time::fmt_z(e.roll.stop));
    }
    println!(
        "\nSETTLED {} pair(s){}",
        settled.len(),
        match (settled.is_empty(), kept.is_some()) {
            (true, _) => "",
            (false, true) => ": they move out with this roll",
            (false, false) => ": they move out with the next roll that adds pairs",
        }
    );
    for id in &settled {
        println!("  {id}");
    }
    println!("\nFLAGGED {}", flagged.len());
    for f in &flagged {
        println!("  {f}");
    }
    println!("\nnotes");
    for n in plan.notes.iter().chain(&settled_notes) {
        println!("  {n}");
    }
    println!("\n{blackouts_path}: {} row(s){}", rows.len(), if blackouts_changed { ", changed" } else { ", unchanged" });

    let mut backup = None;
    if a.write {
        // Cutoffs first: a pair must never be in the registry without its row.
        if blackouts_changed {
            registry_io::write_atomic(&blackouts_path, &blackouts, &|tmp| {
                let text = std::fs::read_to_string(tmp).map_err(|e| e.to_string())?;
                let back: Vec<serde_yaml::Value> = serde_yaml::from_str(&text).map_err(|e| format!("blackout file would not read back: {e}"))?;
                (back.len() == rows.len()).then_some(()).ok_or_else(|| "blackout file would not read back row for row".to_string())
            })?;
        }
        if !plan.add.is_empty() {
            let new_text = registry_io::appended(base, &plan.add)?;
            let bak = format!("{}.bak-roll-{}", a.registry, stamp.replace([':', '-'], ""));
            std::fs::write(&bak, &old.text).map_err(|e| format!("{bak}: {e}"))?;
            // Somebody else may have edited the registry since it was read.
            let unchanged = || match std::fs::read_to_string(&a.registry) {
                Ok(current) if current == old.text => Ok(()),
                Ok(_) => Err(format!("{} changed while this ran; nothing written to it or the archive", a.registry)),
                Err(e) => Err(format!("{}: {e}", a.registry)),
            };
            // The archive first: a pair may be in both files for a moment,
            // never in neither.
            if let Some((_, moved)) = &kept {
                unchanged()?;
                registry_io::write_atomic(&a.archive, &moved.archive, &|tmp| {
                    let text = std::fs::read_to_string(tmp).map_err(|e| e.to_string())?;
                    let back = registry_io::parse(&text).map_err(|e| format!("the archive would not read back: {e}"))?;
                    match moved.ids.iter().find(|id| !back.held.ids.contains(*id)) {
                        Some(id) => Err(format!("the archive would not hold {id}")),
                        None => Ok(()),
                    }
                })?;
                println!("{}: holds the {} settled pair(s) leaving the registry", a.archive, moved.ids.len());
            }
            let want = base.held.ids.len() + plan.add.len();
            registry_io::write_atomic(&a.registry, &new_text, &|tmp| {
                // What the engines will read, through the loader they use.
                let reg = arb_registry::Registry::load(tmp)?;
                if reg.relationships.len() != want {
                    return Err(format!("the engines would read {} pairs, not {want}", reg.relationships.len()));
                }
                if let Some(e) = plan.add.iter().find(|e| !reg.get(&e.id).is_some_and(arb_registry::Relationship::tradable)) {
                    return Err(format!("{} would not read back as tradable", e.id));
                }
                unchanged()
            })?;
            println!("{}: {} -> {want} pairs (backup {bak})", a.registry, old.held.ids.len());
            backup = Some(bak);
        }
    }

    let report = json!({
        "at": stamp,
        "wrote": a.write,
        "pairs_before": old.held.ids.len(),
        "stems": arb_core::roll::STEMS,
        "added": plan.add.iter().map(|e| &e.id).collect::<Vec<_>>(),
        "settled": &settled,
        "moved_out": kept.as_ref().filter(|_| backup.is_some()).map_or(&[][..], |(_, moved)| moved.ids.as_slice()),
        "registry_backup": backup,
        "blackout_rows": rows.len(),
        "flagged": flagged,
        "notes": plan.notes.iter().chain(&settled_notes).collect::<Vec<_>>(),
    });
    let Some(path) = &a.report else { return Ok(()) };
    if let Some(dir) = std::path::Path::new(path).parent() {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    let text = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
    registry_io::write_atomic(path, &text, &|_| Ok(()))
}

fn main() {
    if let Err(e) = run() {
        eprintln!("arb-roll: {e}");
        exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const REGISTRY: &str = "relationships:\n\
        - id: xvus-a\n  legs:\n  - venue: kalshi\n    market_id: KXA-1\n  - venue: polymarket_us\n    market_id: a-1\n\
        - id: 'xvus-gasd-26dec22-gt3p30'\n  legs:\n  - venue: kalshi\n    market_id: KXG-1\n  roll:\n    stop: 5\n    why: w\n\
        - id: xvus-c\n  legs: []\n";

    /// A file of this test's own, holding `text`; `None` for no file there.
    fn archive(name: &str, text: Option<&str>) -> String {
        let path = std::env::temp_dir().join(format!("arb-roll-test-{}-{name}.yaml", std::process::id()));
        let _ = std::fs::remove_file(&path);
        if let Some(text) = text {
            std::fs::write(&path, text).unwrap();
        }
        path.to_string_lossy().into_owned()
    }

    fn ids(of: &[&str]) -> BTreeSet<String> {
        of.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_cut_leaves_the_other_pairs_as_they_were_and_archives_the_rest() {
        let old = registry_io::parse(REGISTRY).unwrap();
        let (kept, moved) = cut(&archive("none", None), &old, &ids(&["xvus-gasd-26dec22-gt3p30"])).unwrap();
        assert_eq!(kept.pairs.iter().map(|p| p.id.as_str()).collect::<Vec<_>>(), ["xvus-a", "xvus-c"]);
        assert!(kept.rolled.is_empty());
        assert_eq!(kept.held.legs[&("kalshi".to_string(), "KXA-1".to_string())], "xvus-a");
        assert_eq!(moved.ids, ["xvus-gasd-26dec22-gt3p30"]);
        let archived = registry_io::parse(&moved.archive).unwrap();
        assert_eq!((archived.pairs.len(), archived.rolled.len()), (1, 1));
        // Onto an archive that holds other pairs: they stay, and it still reads.
        let path = archive("some", Some("relationships:\n- id: old\n  legs: []\n"));
        let (_, moved) = cut(&path, &old, &ids(&["xvus-a", "xvus-c"])).unwrap();
        let archived: Vec<String> = registry_io::parse(&moved.archive).unwrap().pairs.into_iter().map(|p| p.id).collect();
        assert_eq!(archived, ["old", "xvus-a", "xvus-c"]);
    }

    /// Whatever is wrong with the archive is found before anything is
    /// written, so the run can flag it and still add its pairs.
    #[test]
    fn an_archive_that_would_not_read_back_stops_the_cut_not_the_run() {
        let old = registry_io::parse(REGISTRY).unwrap();
        let go = ids(&["xvus-a"]);
        // Not YAML below its first line.
        let path = archive("broken", Some("relationships:\n- id: old\n  legs: [\n"));
        assert!(cut(&path, &old, &go).err().unwrap().contains("would not read back with them added"));
        // An entry the reader cannot take: a leg with no market.
        let path = archive("legless", Some("relationships:\n- id: old\n  legs:\n  - venue: kalshi\n"));
        assert!(cut(&path, &old, &go).err().unwrap().contains("would not read back with them added"));
        // The same id twice, as an append with no check would leave it.
        let path = archive("twice", Some("relationships:\n- id: old\n  legs: []\n- id: old\n  legs: []\n"));
        assert!(cut(&path, &old, &go).err().unwrap().contains("old is in the archive twice"));
        // Not a file that can be read at all.
        assert!(cut(&std::env::temp_dir().to_string_lossy(), &old, &go).is_err());
    }
}
