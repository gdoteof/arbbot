//! `config/registry.yaml`: what it holds, and adding to its end.
//!
//! New entries are appended as text. The file is 4 MB of hand- and
//! script-written YAML that other tools diff; parsing and re-emitting it would
//! rewrite every line.

use std::collections::BTreeSet;
use std::path::Path;

use serde::Deserialize;

use crate::plan::{Entry, Held, Roll};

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
    /// Every pair that carries a `roll` block.
    pub rolled: Vec<(String, Roll)>,
}

pub fn parse(text: &str) -> Result<Loaded, String> {
    let doc: Doc = serde_yaml::from_str(text).map_err(|e| e.to_string())?;
    let mut held = Held::default();
    let mut rolled = Vec::new();
    for r in doc.relationships {
        for l in r.legs {
            held.legs.insert((l.venue, l.market_id), r.id.clone());
        }
        if let Some(roll) = r.roll {
            rolled.push((r.id.clone(), roll));
        }
        if !held.ids.insert(r.id.clone()) {
            return Err(format!("{} is in the registry twice", r.id));
        }
    }
    Ok(Loaded { text: text.to_string(), held, rolled })
}

/// `text` with `add` after its last entry. Checked by reading the result back:
/// every pair that was there still is, and exactly the new ones joined them.
pub fn appended(old: &Loaded, add: &[Entry]) -> Result<String, String> {
    let mut text = old.text.clone();
    if !text.ends_with('\n') {
        text.push('\n');
    }
    text.push_str(&serde_yaml::to_string(add).map_err(|e| e.to_string())?);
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
    }
}
