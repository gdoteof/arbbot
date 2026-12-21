//! arb-roll — add the new instances of the recurring market families.
//!
//!   arb-roll [--write] [--registry config/registry.yaml] [--rollers config/rollers.yaml]
//!            [--blackouts config/exit-blackouts.yaml] [--report FILE]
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

mod plan;
mod registry_io;
mod spec;
mod template;
mod time;
mod venues;

use std::collections::BTreeSet;
use std::process::exit;

use serde_json::json;

struct Args {
    write: bool,
    registry: String,
    rollers: String,
    blackouts: String,
    report: Option<String>,
    creds: String,
    kalshi_key: String,
    listing: Option<String>,
    save_listing: Option<String>,
}

fn args() -> Result<Args, String> {
    let home = std::env::var("HOME").unwrap_or_default();
    let mut a = Args {
        write: false,
        registry: "config/registry.yaml".into(),
        rollers: "config/rollers.yaml".into(),
        blackouts: "config/exit-blackouts.yaml".into(),
        report: None,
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
            "--registry" => a.registry = value()?,
            "--rollers" => a.rollers = value()?,
            "--blackouts" => a.blackouts = value()?,
            "--report" => a.report = Some(value()?),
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
fn fetch(a: &Args, families: &[spec::Family], flagged: &mut Vec<String>) -> Result<venues::Pages, String> {
    if let Some(path) = &a.listing {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
        return serde_json::from_str(&text).map_err(|e| format!("{path}: {e}"));
    }
    let fetcher = venues::Fetcher::new(std::path::Path::new(&a.creds), &a.kalshi_key)?;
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
    Ok(pages)
}

fn run() -> Result<(), String> {
    let a = args()?;
    let families = spec::load(&a.rollers)?;
    let n_families = families.len();
    let registry_text = std::fs::read_to_string(&a.registry).map_err(|e| format!("{}: {e}", a.registry))?;
    let old = registry_io::parse(&registry_text).map_err(|e| format!("{}: {e}", a.registry))?;

    let mut flagged = Vec::new();
    let pages = fetch(&a, &families, &mut flagged)?;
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

    let rolled = old.rolled.iter().map(|(id, r)| (id.as_str(), r)).chain(plan.add.iter().map(|e| (e.id.as_str(), &e.roll)));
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
    println!("\nFLAGGED {}", flagged.len());
    for f in &flagged {
        println!("  {f}");
    }
    println!("\nnotes");
    for n in &plan.notes {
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
            let new_text = registry_io::appended(&old, &plan.add)?;
            let bak = format!("{}.bak-roll-{}", a.registry, stamp.replace([':', '-'], ""));
            std::fs::write(&bak, &old.text).map_err(|e| format!("{bak}: {e}"))?;
            let want = old.held.ids.len() + plan.add.len();
            registry_io::write_atomic(&a.registry, &new_text, &|tmp| {
                // What the engines will read, through the loader they use.
                let reg = arb_registry::Registry::load(tmp)?;
                if reg.relationships.len() != want {
                    return Err(format!("the engines would read {} pairs, not {want}", reg.relationships.len()));
                }
                if let Some(e) = plan.add.iter().find(|e| !reg.get(&e.id).is_some_and(arb_registry::Relationship::tradable)) {
                    return Err(format!("{} would not read back as tradable", e.id));
                }
                // Somebody else may have edited the registry since it was read.
                let current = std::fs::read_to_string(&a.registry).map_err(|e| e.to_string())?;
                (current == old.text).then_some(()).ok_or_else(|| format!("{} changed while this ran; nothing added", a.registry))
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
        "registry_backup": backup,
        "blackout_rows": rows.len(),
        "flagged": flagged,
        "notes": plan.notes,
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
