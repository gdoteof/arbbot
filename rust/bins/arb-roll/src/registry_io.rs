//! `config/registry.yaml`: what it holds, and adding to its end.
//!
//! New entries are appended as text. The file is 4 MB of hand- and
//! script-written YAML that other tools diff; parsing and re-emitting it would
//! rewrite every line.

use std::collections::BTreeSet;
use std::path::Path;

use serde::Deserialize;

use crate::plan::{Entry, Held, Roll};
use crate::purge::Pair;

#[derive(Deserialize)]
struct Doc {
    relationships: Vec<Light>,
}

#[derive(Deserialize)]
struct Light {
    id: String,
    #[serde(default)]
    legs: Vec<LightLeg>,
    #[serde(default)]
    roll: Option<Roll>,
}

#[derive(Deserialize)]
struct LightLeg {
    venue: String,
    market_id: String,
}

pub struct Loaded {
    pub text: String,
    pub held: Held,
    /// Every entry and its legs, in the file's order.
    pub pairs: Vec<Pair>,
    /// Every pair that carries a `roll` block.
    pub rolled: Vec<(String, Roll)>,
    /// Pairs whose id has the rolled shape and that carry no `roll` block: no
    /// cutoff row can be written for them.
    pub blockless: Vec<String>,
}

pub fn parse(text: &str) -> Result<Loaded, String> {
    let doc: Doc = serde_yaml::from_str(text).map_err(|e| e.to_string())?;
    let mut held = Held::default();
    let (mut rolled, mut blockless, mut pairs) = (Vec::new(), Vec::new(), Vec::new());
    for r in doc.relationships {
        pairs.push(Pair { id: r.id.clone(), legs: r.legs.iter().map(|l| (l.venue.clone(), l.market_id.clone())).collect() });
        for l in r.legs {
            held.legs.insert((l.venue, l.market_id), r.id.clone());
        }
        match r.roll {
            Some(roll) => rolled.push((r.id.clone(), roll)),
            None if arb_core::resolve::is_rolled(&r.id) => blockless.push(r.id.clone()),
            None => {}
        }
        if !held.ids.insert(r.id.clone()) {
            return Err(format!("{} is in the registry twice", r.id));
        }
    }
    Ok(Loaded { text: text.to_string(), held, pairs, rolled, blockless })
}

/// `s` as a single-quoted YAML scalar. Every string is written this way: the
/// Python tools read the registry as YAML 1.1, where a bare `yes` is a boolean
/// and a bare `2026-12-19` a date.
fn q(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Registry entries as the text appended to the file, in the file's style.
pub fn entries_yaml(add: &[Entry]) -> String {
    let mut o = String::new();
    for e in add {
        o += &format!("- id: {}\n  type: {}\n  legs:\n", q(&e.id), q(&e.kind));
        for l in &e.legs {
            o += &format!(
                "  - venue: {}\n    market_id: {}\n    side: {}\n    role: {}\n",
                q(&l.venue),
                q(&l.market_id),
                q(&l.side),
                q(&l.role)
            );
        }
        o += &format!(
            "  direction: {}\n  rule_citations:\n    kalshi: {}\n    polymarket_us: {}\n  verdict: {}\n  caveats:\n",
            q(&e.direction),
            q(&e.rule_citations.kalshi),
            q(&e.rule_citations.polymarket_us),
            q(&e.verdict)
        );
        for c in &e.caveats {
            o += &format!("  - {}\n", q(c));
        }
        o += &format!(
            "  vetted_by: {}\n  confidence: {}\n  vetted_at: {}\n  oracle_risk: {}\n  tranche: {}\n",
            q(&e.vetted_by),
            q(&e.confidence),
            q(&e.vetted_at),
            q(&e.oracle_risk),
            q(&e.tranche)
        );
        if let Some(c) = &e.category {
            o += &format!("  category: {}\n", q(c));
        }
        o += &format!("  roll:\n    stop: {}\n    why: {}\n", e.roll.stop, q(&e.roll.why));
        if !e.roll.windows.is_empty() {
            o += "    windows:\n";
        }
        for w in &e.roll.windows {
            o += &format!("    - from: {}\n      until: {}\n      why: {}\n", w.from, w.until, q(&w.why));
        }
    }
    o
}

/// `text` with `add` after its last entry. Checked by reading the result back:
/// every pair that was there still is, and exactly the new ones joined them.
pub fn appended(old: &Loaded, add: &[Entry]) -> Result<String, String> {
    let mut text = old.text.clone();
    if !text.ends_with('\n') {
        text.push('\n');
    }
    let block = entries_yaml(add);
    // A scalar with a line break in it would read back as something else.
    let back: Vec<Entry> = serde_yaml::from_str(&block).map_err(|e| format!("the new entries would not read back: {e}"))?;
    if back != add {
        return Err("the new entries would not read back as written".into());
    }
    text.push_str(&block);
    let new = parse(&text).map_err(|e| format!("the registry would not read back: {e}"))?;
    let want: BTreeSet<String> = old.held.ids.iter().cloned().chain(add.iter().map(|e| e.id.clone())).collect();
    if new.held.ids != want || want.len() != old.held.ids.len() + add.len() {
        return Err("the registry would not hold exactly the old pairs and the new ones".into());
    }
    for e in add {
        let read_back = new.rolled.iter().find(|(id, _)| *id == e.id).map(|(_, r)| r);
        if read_back != Some(&e.roll) {
            return Err(format!("{} would not read back with its roll block", e.id));
        }
    }
    Ok(text)
}

/// Write beside `path`, let `check` read the new file, and rename it over the
/// old one: a reader sees the old file or the new one and never part of either.
pub fn write_atomic(path: &str, contents: &str, check: &dyn Fn(&str) -> Result<(), String>) -> Result<(), String> {
    let p = Path::new(path);
    let name = p.file_name().and_then(|n| n.to_str()).ok_or_else(|| format!("{path}: not a file path"))?;
    let tmp = p.with_file_name(format!(".{name}.arb-roll.tmp"));
    let tmp_str = tmp.to_string_lossy().into_owned();
    std::fs::write(&tmp, contents).map_err(|e| format!("{tmp_str}: {e}"))?;
    if let Err(e) = check(&tmp_str) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    std::fs::rename(&tmp, p).map_err(|e| format!("{path}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{Citations, Leg, RollWindow};

    const OLD: &str = "relationships:\n- id: xvus-a\n  type: cross-venue-equivalent\n  legs:\n  - venue: kalshi\n    market_id: KXA-1\n    side: 'yes'\n    role: taker\n  - venue: polymarket_us\n    market_id: a-1\n    side: 'yes'\n    role: taker\n  verdict: equivalent\n- id: pm-only\n  type: exclusive\n  legs: []";

    fn entry(id: &str) -> Entry {
        let leg = |venue: &str, m: &str| Leg { venue: venue.into(), market_id: m.into(), side: "yes".into(), role: "taker".into() };
        Entry {
            id: id.into(),
            kind: "cross-venue-equivalent".into(),
            legs: vec![leg("kalshi", "KXAAAGASW-26DEC28-3.340"), leg("polymarket_us", "usgas-week-2026-12-28-gt3p34")],
            direction: "outcome(kalshi K) == outcome(polymarket_us P)".into(),
            rule_citations: Citations { kalshi: "If gas: is > $3.34, then Yes.".into(), polymarket_us: "Yes if 'gas' > $3.34 # not a comment".into() },
            verdict: "equivalent-with-caveat".into(),
            caveats: vec!["Rolled 2026-12-21 by arb-roll: word for word.".into()],
            vetted_by: "agent".into(),
            confidence: "0.95".into(),
            vetted_at: "2026-12-21".into(),
            oracle_risk: "low".into(),
            tranche: "head".into(),
            category: None,
            roll: Roll { stop: 1_798_347_600, why: "AAA".into(), windows: vec![RollWindow { from: 1, until: 2, why: "w".into() }] },
        }
    }

    #[test]
    fn new_pairs_go_on_the_end_and_the_rest_is_untouched() {
        let old = parse(OLD).unwrap();
        assert_eq!(old.held.legs[&("kalshi".to_string(), "KXA-1".to_string())], "xvus-a");
        assert!(old.rolled.is_empty());
        let add = [entry("xvus-gasw-26dec28-gt3p34"), entry("xvus-gasw-26dec28-gt3p35")];
        let text = appended(&old, &add).unwrap();
        assert!(text.starts_with(OLD), "the old text is a prefix, byte for byte");
        let new = parse(&text).unwrap();
        assert_eq!(new.held.ids.len(), 4);
        assert_eq!(new.rolled.len(), 2);
        assert_eq!(new.rolled[0].1, add[0].roll);
        // Quoted, so a YAML 1.1 reader sees strings where it would see a
        // boolean, a date and a float.
        for line in ["    side: 'yes'\n", "  vetted_at: '2026-12-21'\n", "  confidence: '0.95'\n", "    stop: 1798347600\n"] {
            assert!(text.contains(line), "{line:?} not in:\n{}", &text[OLD.len()..]);
        }
        assert!(text.contains("polymarket_us: 'Yes if ''gas'' > $3.34 # not a comment'\n"));
        let mut odd = entry("xvus-gasw-26dec28-gt3p37");
        odd.caveats[0] = "two\nlines".into();
        assert!(appended(&old, &[odd]).unwrap_err().contains("would not read back as written"));

        // What the engines read: the same entries, through the registry crate.
        let dir = std::env::temp_dir().join(format!("arb-roll-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("registry.yaml");
        let refused = write_atomic(path.to_str().unwrap(), &text, &|_| Err("no".into()));
        assert_eq!((refused, path.exists()), (Err("no".to_string()), false), "a failed check leaves nothing");
        write_atomic(path.to_str().unwrap(), &text, &|_| Ok(())).unwrap();
        let reg = arb_registry::Registry::load(path.to_str().unwrap()).unwrap();
        let r = reg.get("xvus-gasw-26dec28-gt3p34").unwrap();
        assert!(r.tradable());
        assert_eq!(r.legs[1].market_id, "usgas-week-2026-12-28-gt3p34");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1, "no temp file is left behind");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn an_id_cannot_be_added_twice() {
        let old = parse(OLD).unwrap();
        assert!(appended(&old, &[entry("xvus-a")]).is_err());
        assert!(appended(&old, &[entry("xvus-b"), entry("xvus-b")]).is_err());
        assert!(parse(&format!("{OLD}\n- id: xvus-a\n  legs: []\n")).is_err());
        // A rolled-shape id somebody added by hand, with no roll block.
        let hand = parse(&format!("{OLD}\n- id: xvus-gasw-27jan04-gt3p10\n  legs: []\n- id: xvus-hormuz-26dec27-pk-ge9\n  legs: []\n")).unwrap();
        assert_eq!(hand.blockless, ["xvus-gasw-27jan04-gt3p10"], "a hand-added instance with a static date row is not one");
    }
}
