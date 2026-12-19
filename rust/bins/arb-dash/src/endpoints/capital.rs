//! The root view reads the trader's automatic venue snapshot, never report exports.
use crate::Args;
use arb_registry::Registry;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const EXECUTABLE_MARK_MAX_AGE_S: u64 = 180;
/// `arb-trader`'s own limit on its lot marks (`taketake::MAX_MARKS_AGE_S`).
const LOT_MARKS_MAX_AGE_S: u64 = 900;
/// How old the recorder's newest health line may be before the recorder itself
/// counts as down: the engine's limit (`engine::feed_health` in arb-trader).
const HEALTH_MAX_AGE_S: f64 = 30.;
/// A leg, or what is left of one after matching, under this many contracts is
/// dust: listed, never matched and never shown as exposure.
const DUST_CONTRACTS: f64 = 1.;
const QTY_EPSILON: f64 = 0.005;
pub(crate) fn number(v: &Value) -> Option<f64> {
    let n = v.as_f64().or_else(|| v.as_str()?.parse().ok())?;
    n.is_finite().then_some(n)
}
fn executable_mark_fresh(h: &Value, now: u64, snapshot_fresh: bool) -> bool {
    snapshot_fresh
        && h["executable_mark_at"]
            .as_u64()
            .is_some_and(|at| at <= now && now - at <= EXECUTABLE_MARK_MAX_AGE_S)
}

/// One relationship's open ledger lots as the trader marks them: all-in cost,
/// the profit locked to resolution, and what both legs fetch now net of exit
/// fees. `liq` and the APR cover only the lots the trader could price.
#[derive(Default)]
struct Lots {
    count: u64,
    priced: u64,
    qty: f64,
    cost: f64,
    locked: f64,
    liq: f64,
    apr_by_liq: f64,
    apr_lots: u64,
    resolves_by: Option<String>,
    resolves_estimated: bool,
}

/// `data/exec/marks.json` by relationship, when the trader wrote it, how many
/// open lots it could give no cost basis and so left out, and why its books
/// cannot be assumed current, if they cannot.
#[derive(Default)]
struct LotMarks {
    lots: BTreeMap<String, Lots>,
    at: Option<u64>,
    unpriced: u64,
    feeds_down: Option<String>,
}

/// The engine's own feed-health evidence, read as the engine reads it: the
/// recorder's newest health line must be recent and must say both order
/// venues' sockets are live, and a feed it does not name is not a live one.
/// Lot marks are priced off books of any age, so this is all that tells a
/// quiet book from a frozen one.
fn feeds_down(newest: Option<&Value>, now: u64) -> Option<String> {
    let Some((line, ts)) = newest.and_then(|line| Some((line, line["ts"].as_f64()?))) else {
        return Some("the recorder's health file is unreadable".into());
    };
    let age = now as f64 - ts;
    if age > HEALTH_MAX_AGE_S {
        return Some(format!("the recorder has been silent for {age:.0}s"));
    }
    ["kalshi-ws", "polymarket_us-ws"]
        .into_iter()
        .find(|feed| line["stale"][feed] != false)
        .map(|feed| format!("the recorder reports {feed} stale"))
}

fn lot_marks(doc: &Value, at: Option<u64>) -> LotMarks {
    let mut lots: BTreeMap<String, Lots> = BTreeMap::new();
    for p in doc["positions"].as_array().into_iter().flatten() {
        let (Some(rel), Some(qty), Some(cost), Some(locked)) = (
            p["relationship_id"].as_str(),
            number(&p["qty"]),
            number(&p["cost_usd"]),
            number(&p["locked_profit_usd"]),
        ) else {
            continue;
        };
        let l = lots.entry(rel.to_string()).or_default();
        l.count += 1;
        l.qty += qty;
        l.cost += cost;
        l.locked += locked;
        if let Some(liq) = number(&p["liq_value_usd"]) {
            l.priced += 1;
            l.liq += liq;
            if let Some(apr) = number(&p["forward_hold_apr"]) {
                l.apr_by_liq += apr * liq;
                l.apr_lots += 1;
            }
        }
        if l.resolves_by.is_none() {
            l.resolves_by = p["resolves_by"].as_str().map(String::from);
            l.resolves_estimated = p["resolves_estimated"] == true;
        }
    }
    let unpriced = doc["totals"]["unpriced_positions"].as_u64().unwrap_or(0);
    LotMarks { lots, at, unpriced, feeds_down: None }
}

fn label(rel: &arb_registry::Relationship) -> &str {
    rel.direction
        .as_deref()
        .and_then(|d| d.rsplit_once(':').map(|(_, label)| label.trim()))
        .filter(|label| !label.is_empty() && label.len() <= 80)
        .unwrap_or_else(|| rel.id.strip_prefix("xvus-").unwrap_or(&rel.id))
}

/// Split every venue position into what is matched across the two venues, what
/// is left unmatched, and dust.
///
/// A relationship's two legs match when they point opposite ways, for the
/// smaller of the two quantities; the rest of the larger leg is unmatched, and
/// a leg under one contract matches nothing. A
/// matched row takes its cost, payout and liquidation value from the trader's
/// lot marks, per contract, on the quantity the venues hold. The value now
/// needs every lot priced, the marks fresh and the feeds they were priced off
/// live. A lot the venues do not match is listed under `ledger_only` and
/// counted nowhere.
fn position_map(
    snapshot: &Value,
    registry: Option<&Registry>,
    marks: &LotMarks,
    now: u64,
    snapshot_fresh: bool,
) -> Value {
    // (venue, market) -> (signed YES quantity, holding)
    let mut holdings: BTreeMap<(&str, String), (f64, &Value)> = BTreeMap::new();
    let mut unreadable = 0;
    for venue in ["kalshi", "polymarket_us"] {
        for h in snapshot["accounts"][venue]["holdings"]
            .as_array()
            .into_iter()
            .flatten()
        {
            match (h["market"].as_str(), number(&h["quantity"])) {
                (Some(_), Some(qty)) if qty.abs() <= QTY_EPSILON => {}
                (Some(market), Some(qty)) => {
                    holdings.insert((venue, market.into()), (qty, h));
                }
                _ => unreadable += 1,
            }
        }
    }
    let marks_fresh = marks.feeds_down.is_none()
        && marks
            .at
            .is_some_and(|at| at <= now && now - at <= LOT_MARKS_MAX_AGE_S);
    let side = |qty: f64| if qty > 0. { "YES" } else { "NO" };
    // `qty` contracts of one venue leg, with that share of the leg's value.
    let part = |rel: Option<(&str, &str)>, venue: &str, market: &str, held: (f64, &Value), qty: f64| {
        let (signed, h) = held;
        let value = number(&h["value_usd"]);
        json!({
            "relationship_id": rel.map(|r| r.0), "label": rel.map_or(market, |r| r.1),
            "venue": venue, "market": market, "side": side(signed),
            "qty": qty, "held_qty": signed.abs(),
            "value_usd": value.map(|v| v * qty / signed.abs()),
            "mark": value.map(|v| v / signed.abs()),
            "mark_updated_at": h["mark_updated_at"],
            "executable_mark_at": h["executable_mark_at"],
            "mark_fresh": executable_mark_fresh(h, now, snapshot_fresh),
        })
    };

    let (mut matched, mut unmatched, mut dust) = (Vec::new(), Vec::new(), Vec::new());
    // The contracts of each holding no match has taken yet, and the first
    // relationship to name it: a market two relationships share is matched
    // and listed once.
    let mut left: BTreeMap<(&str, String), f64> = holdings
        .iter()
        .map(|(key, (qty, _))| (key.clone(), qty.abs()))
        .collect();
    let mut claimed: BTreeMap<(&str, String), (&str, &str)> = BTreeMap::new();
    let mut matched_rels = BTreeSet::new();
    for rel in registry.into_iter().flat_map(|r| &r.relationships) {
        let market = |venue: &str| {
            rel.legs
                .iter()
                .find(|l| l.venue == venue)
                .map(|l| l.market_id.as_str())
        };
        let (Some(km), Some(pm)) = (market("kalshi"), market("polymarket_us")) else {
            continue;
        };
        let legs = [("kalshi", km.to_string()), ("polymarket_us", pm.to_string())];
        for leg in legs.iter().filter(|leg| holdings.contains_key(leg)) {
            claimed
                .entry(leg.clone())
                .or_insert((rel.id.as_str(), label(rel)));
        }
        let (Some((k, _)), Some((p, _))) = (holdings.get(&legs[0]), holdings.get(&legs[1])) else {
            continue;
        };
        let qty = left[&legs[0]].min(left[&legs[1]]);
        if k.signum() == p.signum() || qty < DUST_CONTRACTS {
            continue;
        }
        for leg in &legs {
            if let Some(left) = left.get_mut(leg) {
                *left -= qty;
            }
        }
        let lots = marks.lots.get(&rel.id).filter(|l| l.qty > 0.);
        let on_held = |total: f64, l: &Lots| total / l.qty * qty;
        let par = lots.map(|l| on_held(l.cost + l.locked, l));
        let value_now = lots
            .filter(|l| marks_fresh && l.priced == l.count)
            .map(|l| on_held(l.liq, l));
        matched.push(json!({
            "relationship_id": rel.id, "label": label(rel), "qty": qty,
            "veto": rel.veto(),
            "kalshi": {"market": km, "side": side(*k)},
            "polymarket_us": {"market": pm, "side": side(*p)},
            "lots": lots.map(|l| json!({"count": l.count, "priced": l.priced, "qty": l.qty})),
            "resolves_by": lots.and_then(|l| l.resolves_by.as_deref()),
            "resolves_estimated": lots.is_some_and(|l| l.resolves_estimated),
            "paid_usd": lots.map(|l| on_held(l.cost, l)),
            "par_usd": par,
            "now_usd": value_now,
            "carry_left_usd": par.zip(value_now).map(|(par, v)| par - v),
            "apr_pct": lots
                .filter(|l| marks_fresh && l.apr_lots == l.count && l.liq > 0.)
                .map(|l| l.apr_by_liq / l.liq),
        }));
        matched_rels.insert(rel.id.as_str());
    }
    for (key, held) in &holdings {
        let rest = left[key];
        let row = part(claimed.get(key).copied(), key.0, &key.1, *held, rest);
        if rest >= DUST_CONTRACTS {
            unmatched.push(row);
        } else if rest > QTY_EPSILON {
            dust.push(row);
        }
    }

    // Largest first; a row with no figure sorts after every row that has one.
    let by = |key: &'static str, then: &'static str| {
        move |a: &Value, b: &Value| {
            let n = |v: &Value, k: &str| number(&v[k]).unwrap_or(f64::NEG_INFINITY);
            n(b, key).total_cmp(&n(a, key)).then(n(b, then).total_cmp(&n(a, then)))
        }
    };
    matched.sort_by(by("carry_left_usd", "par_usd"));
    unmatched.sort_by(by("value_usd", "qty"));
    dust.sort_by(by("value_usd", "qty"));

    let ledger_only: Vec<Value> = marks
        .lots
        .iter()
        .filter(|(id, _)| !matched_rels.contains(id.as_str()))
        .map(|(id, l)| {
            let rel = registry.and_then(|r| r.relationships.iter().find(|rel| &rel.id == id));
            json!({
                "relationship_id": id, "label": rel.map_or(id.as_str(), label),
                "qty": l.qty, "cost_usd": l.cost, "locked_profit_usd": l.locked,
            })
        })
        .collect();
    json!({
        "matched": matched, "unmatched": unmatched, "dust": dust,
        "ledger_only": ledger_only, "unreadable": unreadable,
        "dust_below_contracts": DUST_CONTRACTS,
        "lot_marks": {
            "at": marks.at, "max_age_s": LOT_MARKS_MAX_AGE_S,
            "feeds_down": marks.feeds_down, "unpriced_positions": marks.unpriced,
        },
    })
}

fn build(
    mut snapshot: Value,
    funding: Option<Value>,
    registry: Option<&Registry>,
    marks: &LotMarks,
    now: u64,
    alive: bool,
) -> Value {
    let at = snapshot["at"].as_u64().unwrap_or(0);
    let max = snapshot["max_age_s"].as_u64().unwrap_or(0);
    let fresh = alive && at <= now && max > 0 && now - at <= max;
    let Some(accounts) = snapshot["accounts"].as_object() else {
        return json!({"error":"No usable venue capital snapshot yet"});
    };
    if accounts.len() != 2
        || !accounts.contains_key("kalshi")
        || !accounts.contains_key("polymarket_us")
    {
        return json!({"error":"Incomplete venue capital snapshot; both accounts are required"});
    }
    let mut cash = 0.;
    let mut reserved = 0.;
    let mut positions = 0.;
    let mut equity = 0.;
    let mut deposits = 0.;
    let mut credits = 0.;
    let mut funding_known = true;
    for (venue, a) in accounts {
        let fields = [
            "available_cash_usd",
            "reserved_cash_usd",
            "positions_value_usd",
            "equity_usd",
        ];
        let values: Option<Vec<f64>> = fields.iter().map(|k| number(&a[k])).collect();
        let Some(v) = values else {
            return json!({"error":"Unreadable venue capital amount"});
        };
        cash += v[0];
        reserved += v[1];
        positions += v[2];
        equity += v[3];
        match funding.as_ref().and_then(|f| number(&f[venue])) {
            Some(n) => deposits += n,
            None => funding_known = false,
        }
        credits += funding.as_ref().and_then(|f| number(&f["credits_usd"][venue])).unwrap_or(0.);
    }
    let k = &snapshot["accounts"]["kalshi"];
    let holdings = k["holdings"].as_array();
    let count = holdings.map_or(0, Vec::len);
    let marked: Vec<f64> = holdings
        .into_iter()
        .flatten()
        .filter(|h| executable_mark_fresh(h, now, fresh))
        .filter_map(|h| number(&h["value_usd"]))
        .collect();
    let subtotal: f64 = marked.iter().sum();
    let complete = holdings.is_some() && marked.len() == count;
    snapshot["kalshi_reconciliation"] = json!({
        "positions": count, "marked_positions": marked.len(), "complete": complete,
        "marked_subtotal_usd": subtotal,
        "difference_usd": complete.then(|| subtotal - number(&k["positions_value_usd"]).unwrap()),
    });
    snapshot["fresh"] = json!(fresh);
    snapshot["age_s"] = json!(now.saturating_sub(at));
    snapshot["producer_alive"] = json!(alive);
    snapshot["funding"] = funding.unwrap_or(Value::Null);
    snapshot["totals"] = json!({"available_cash_usd":cash,"reserved_cash_usd":reserved,"positions_value_usd":positions,
        "equity_usd":equity,"deposits_usd":funding_known.then_some(deposits),"credits_usd":funding_known.then_some(credits),
        "profit_usd":funding_known.then_some(equity-deposits),"return_pct":(funding_known && deposits>0.).then_some((equity/deposits-1.)*100.)});
    snapshot["position_map"] = position_map(&snapshot, registry, marks, now, fresh);
    snapshot
}
/// Every funding flow in the venue-history archive `arb-venue-sync` keeps in
/// `data/venue/`, booked through `arb_ledger::funding` exactly as the books
/// book it. Any missing file or refused row is an error, never a smaller total.
pub(crate) fn funding_flows(a: &Args) -> Result<Vec<arb_ledger::funding::Flow>, String> {
    fn read<T: serde::de::DeserializeOwned>(path: &str) -> Result<T, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
        serde_json::from_str(&text).map_err(|e| format!("{path}: {e}"))
    }
    let deposits: Vec<arb_ledger::kalshi::Deposit> = read(&format!("{}/kalshi_deposits.json", a.kalshi_dir))?;
    let withdrawals: Vec<arb_ledger::kalshi::Deposit> = read(&format!("{}/kalshi_withdrawals.json", a.kalshi_dir))?;
    let activities: Vec<Value> = read(&format!("{}/pmus_activities.json", a.pmus_dir))?;
    let mut cx = arb_core::scan::Cx::default();
    let mut entries = arb_ledger::funding::kalshi(&mut cx, &deposits, &withdrawals)?;
    entries.extend(arb_ledger::funding::pmus(&mut cx, &activities)?);
    Ok(arb_ledger::funding::flows(&mut cx, &entries))
}

/// Capital in and venue credits per venue, as `build` reads them, or an
/// `error` object that leaves every funding-derived figure unknown.
fn funding_value(a: &Args) -> Value {
    let flows = match funding_flows(a) {
        Ok(f) => f,
        Err(e) => return json!({"error": e}),
    };
    let mut cx = arb_core::scan::Cx::default();
    let totals = arb_ledger::funding::totals(&mut cx, &flows);
    let mut v = json!({"source": "venue history (arb-venue-sync)", "credits_usd": {}});
    for venue in ["kalshi", "polymarket_us"] {
        let (capital, credit) = totals.get(venue).map_or(("0".into(), "0".into()), |(c, k)| (c.to_string(), k.to_string()));
        v[venue] = json!(capital);
        v["credits_usd"][venue] = json!(credit);
    }
    let sync = format!("{}/sync.json", a.kalshi_dir);
    v["synced_at"] = std::fs::read_to_string(&sync)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .map_or(Value::Null, |s| s["at"].clone());
    v
}

pub fn json(a: &Args) -> String {
    let path = format!("{}/exec/capital.json", a.data_dir);
    let snapshot: Value = match std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
    {
        Some(v) => v,
        None => {
            return json!({"error":"Waiting for the trader's automatic venue capital poll"})
                .to_string()
        }
    };
    let funding = Some(funding_value(a));
    let alive = snapshot["pid"].as_u64().is_some_and(|pid| {
        std::fs::read(format!("/proc/{pid}/cmdline"))
            .ok()
            .is_some_and(|b| String::from_utf8_lossy(&b).contains("arb-trader"))
    });
    let registry = Registry::load(&a.registry);
    let now = arb_core::clock::now_secs();
    let marks_path = format!("{}/exec/marks.json", a.data_dir);
    let marks = std::fs::read_to_string(&marks_path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .map(|doc| {
            let at = super::age_secs(&marks_path).map(|age| now.saturating_sub(age));
            let health = super::now::tail_json(&format!("{}/health.jsonl", a.data_dir), 4096);
            LotMarks { feeds_down: feeds_down(health.last(), now), ..lot_marks(&doc, at) }
        })
        .unwrap_or_default();
    let mut v = build(snapshot, funding, registry.as_ref().ok(), &marks, now, alive);
    if let (Err(e), Some(map)) = (&registry, v.get_mut("position_map")) {
        map["registry_error"] = json!(e);
    }
    v.to_string()
}
#[cfg(test)]
mod tests {
    use super::*;
    fn snapshot() -> Value {
        json!({"at":100,"max_age_s":180,"accounts":{"kalshi":{"available_cash_usd":"20","reserved_cash_usd":"5","positions_value_usd":"80","equity_usd":"105"},"polymarket_us":{"available_cash_usd":"0","reserved_cash_usd":"0","positions_value_usd":"0","equity_usd":"0"}}})
    }
    #[test]
    fn reconciliation_requires_every_position_and_preserves_venue_equity() {
        let mut s = snapshot();
        s["accounts"]["kalshi"]["holdings"] = json!([
            {"value_usd":"50", "executable_mark_at":100},
            {"value_usd":null, "executable_mark_at":100}
        ]);
        let a = build(s.clone(), None, None, &LotMarks::default(), 110, true);
        assert_eq!(a["kalshi_reconciliation"]["difference_usd"], Value::Null);
        assert_eq!(a["kalshi_reconciliation"]["marked_subtotal_usd"], 50.);
        assert_eq!(a["totals"]["equity_usd"], 105.);
        s["accounts"]["kalshi"]["holdings"][1]["value_usd"] = json!("25");
        let a = build(s, None, None, &LotMarks::default(), 110, true);
        assert_eq!(a["kalshi_reconciliation"]["difference_usd"], -5.);
        assert_eq!(a["kalshi_reconciliation"]["complete"], true);
        assert_eq!(a["totals"]["equity_usd"], 105.);
    }
    #[test]
    fn deposits_only_change_profit_never_capital() {
        let a = build(
            snapshot(),
            Some(json!({"kalshi":"100","polymarket_us":"0"})),
            None,
            &LotMarks::default(),
            110,
            true,
        );
        let b = build(
            snapshot(),
            Some(json!({"kalshi":"99999","polymarket_us":"0"})),
            None,
            &LotMarks::default(),
            110,
            true,
        );
        assert_eq!(a["totals"]["equity_usd"], b["totals"]["equity_usd"]);
        assert_eq!(a["totals"]["profit_usd"], 5.);
        assert_eq!(a["totals"]["credits_usd"], 0.);
        let c = build(
            snapshot(),
            Some(json!({"kalshi":"100","polymarket_us":"0","credits_usd":{"polymarket_us":"3"}})),
            None,
            &LotMarks::default(),
            110,
            true,
        );
        assert_eq!(c["totals"]["profit_usd"], 5., "a credit is profit, not capital");
        assert_eq!(c["totals"]["credits_usd"], 3.);
        let unknown = build(snapshot(), Some(json!({"error":"x"})), None, &LotMarks::default(), 110, true);
        assert_eq!(unknown["totals"]["profit_usd"], Value::Null);
        assert_eq!(a["fresh"], true);
    }
    #[test]
    fn stale_dead_future_and_missing_funding_are_explicit() {
        assert_eq!(
            build(snapshot(), None, None, &LotMarks::default(), 281, true)["fresh"],
            false
        );
        assert_eq!(
            build(snapshot(), None, None, &LotMarks::default(), 110, false)["fresh"],
            false
        );
        assert_eq!(
            build(snapshot(), None, None, &LotMarks::default(), 99, true)["fresh"],
            false
        );
        assert_eq!(
            build(snapshot(), None, None, &LotMarks::default(), 110, true)["totals"]["profit_usd"],
            Value::Null
        );
    }

    fn registry(name: &str, rels: &[(&str, &str, &str)]) -> Registry {
        let path = std::env::temp_dir().join(format!("capital-{name}-{}.yaml", std::process::id()));
        let mut yaml = String::from("relationships:\n");
        for (id, k, p) in rels {
            yaml += &format!("- id: {id}\n  legs:\n  - {{ venue: kalshi, market_id: {k} }}\n  - {{ venue: polymarket_us, market_id: {p} }}\n");
        }
        std::fs::write(&path, yaml).unwrap();
        let registry = Registry::load(path.to_str().unwrap()).unwrap();
        let _ = std::fs::remove_file(path);
        registry
    }
    fn holdings(s: &mut Value, kalshi: Value, pmus: Value) {
        s["accounts"]["kalshi"]["holdings"] = kalshi;
        s["accounts"]["polymarket_us"]["holdings"] = pmus;
    }
    fn close(v: &Value, want: f64) -> bool {
        number(v).is_some_and(|got| (got - want).abs() < 1e-9)
    }

    #[test]
    fn a_pair_splits_into_its_match_and_what_is_left_over() {
        let mut s = snapshot();
        holdings(
            &mut s,
            json!([{"market":"K", "quantity":"46", "value_usd":"4.6", "executable_mark_at":100}]),
            json!([{"market":"P", "quantity":"-25", "value_usd":"21.25"}]),
        );
        let registry = registry("split", &[("xvus-test-outcome", "K", "P")]);
        // Two lots, 20 contracts: $18 all-in, $2 locked, $17 on the books now.
        let marks = lot_marks(
            &json!({"positions":[
                {"relationship_id":"xvus-test-outcome","qty":12,"cost_usd":10.8,"locked_profit_usd":1.2,
                 "liq_value_usd":10.2,"forward_hold_apr":100.0,"resolves_by":"2027-01-11","resolves_estimated":true},
                {"relationship_id":"xvus-test-outcome","qty":8,"cost_usd":7.2,"locked_profit_usd":0.8,
                 "liq_value_usd":6.8,"forward_hold_apr":50.0,"resolves_by":"2027-01-11","resolves_estimated":true},
            ]}),
            Some(100),
        );
        let a = build(s, None, Some(&registry), &marks, 110, true);
        let map = &a["position_map"];
        let m = &map["matched"][0];
        assert_eq!(map["matched"].as_array().unwrap().len(), 1);
        assert_eq!(m["label"], "test-outcome");
        assert_eq!(m["qty"], 25.);
        assert_eq!(m["kalshi"]["side"], "YES");
        assert_eq!(m["polymarket_us"]["side"], "NO");
        assert_eq!(m["lots"], json!({"count":2, "priced":2, "qty":20.}));
        assert_eq!(m["resolves_by"], "2027-01-11");
        // The lots' per-contract figures, on the 25 contracts the venues hold.
        assert!(close(&m["paid_usd"], 22.5));
        assert!(close(&m["par_usd"], 25.));
        assert!(close(&m["now_usd"], 21.25));
        assert!(close(&m["carry_left_usd"], 3.75));
        assert!(close(&m["apr_pct"], (100. * 10.2 + 50. * 6.8) / 17.));

        let u = &map["unmatched"][0];
        assert_eq!(map["unmatched"].as_array().unwrap().len(), 1);
        assert_eq!((&u["venue"], &u["side"]), (&json!("kalshi"), &json!("YES")));
        assert_eq!(u["qty"], 21.);
        assert_eq!(u["held_qty"], 46.);
        assert!(close(&u["value_usd"], 2.1));
        assert!(close(&u["mark"], 0.1));
        assert_eq!(u["mark_fresh"], true);
        assert_eq!(map["dust"], json!([]));
        assert_eq!(map["ledger_only"], json!([]));
        assert_eq!(a["totals"]["equity_usd"], 105.);
    }

    #[test]
    fn anything_under_one_contract_is_dust_and_never_matches() {
        let mut s = snapshot();
        holdings(
            &mut s,
            json!([
                {"market":"K1", "quantity":"-23.83", "value_usd":"11.915"},
                {"market":"K2", "quantity":"1.69"},
                {"market":"K3", "quantity":"5"},
                {"market":"K5", "quantity":"0"},
                {"market":"STRAY", "quantity":"-3"},
                {"market":"TORN", "quantity":"x"},
            ]),
            json!([
                {"market":"P1", "quantity":"0.01", "value_usd":"0.004"},
                {"market":"P2", "quantity":"-1.13", "value_usd":"1.1187"},
                {"market":"P3", "quantity":"2"},
                {"market":"P4", "quantity":"0.2", "value_usd":"0.1"},
            ]),
        );
        let registry = registry(
            "dust",
            &[("xvus-a", "K1", "P1"), ("xvus-b", "K2", "P2"), ("xvus-c", "K3", "P3"), ("xvus-d", "K4", "P4"), ("xvus-e", "K5", "P5")],
        );
        let a = build(s, None, Some(&registry), &LotMarks::default(), 110, true);
        let map = &a["position_map"];
        let rows = |list: &str| -> Vec<(String, String, f64)> {
            map[list]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| (r["label"].as_str().unwrap().into(), r["venue"].as_str().unwrap_or("both").into(), number(&r["qty"]).unwrap()))
                .collect()
        };
        // A leg of 0.01 is not a hedge: the 23.83 across from it is all unmatched.
        // Two legs the same way round match nothing.
        assert_eq!(rows("matched"), [("b".into(), "both".into(), 1.13)]);
        assert_eq!(
            rows("unmatched"),
            [("a".into(), "kalshi".into(), 23.83), ("c".into(), "kalshi".into(), 5.), ("STRAY".into(), "kalshi".into(), 3.), ("c".into(), "polymarket_us".into(), 2.)]
        );
        let dust = rows("dust");
        assert_eq!(dust.len(), 3);
        assert!(dust.contains(&("a".into(), "polymarket_us".into(), 0.01)));
        assert!(dust.contains(&("d".into(), "polymarket_us".into(), 0.2)));
        assert!(dust.iter().any(|(label, venue, qty)| label == "b" && venue == "kalshi" && (qty - 0.56).abs() < 1e-9));
        // No lot marks: the match stands, its cost and carry are unknown.
        assert_eq!(map["matched"][0]["lots"], Value::Null);
        assert_eq!(map["matched"][0]["paid_usd"], Value::Null);
        assert_eq!(map["matched"][0]["carry_left_usd"], Value::Null);
        assert_eq!(map["unmatched"][2]["relationship_id"], Value::Null);
        assert_eq!(map["unreadable"], 1);
    }

    #[test]
    fn carry_needs_every_lot_priced_and_marks_the_trader_wrote_recently() {
        let mut s = snapshot();
        holdings(&mut s, json!([{"market":"K", "quantity":"10"}]), json!([{"market":"P", "quantity":"-10"}]));
        let registry = registry("carry", &[("xvus-test-outcome", "K", "P")]);
        let lot = |liq: Value| json!({"relationship_id":"xvus-test-outcome","qty":5,"cost_usd":4.0,
            "locked_profit_usd":1.0,"liq_value_usd":liq,"forward_hold_apr":80.0});
        let priced = json!({"positions":[lot(json!(4.5)), lot(json!(4.5))]});
        let row = |doc: &Value, at: Option<u64>, now: u64| {
            build(s.clone(), None, Some(&registry), &lot_marks(doc, at), now, true)["position_map"]["matched"][0].clone()
        };

        let fresh = row(&priced, Some(100), 1000);
        assert!(close(&fresh["now_usd"], 9.));
        assert!(close(&fresh["carry_left_usd"], 1.));
        assert!(close(&fresh["apr_pct"], 80.));

        // One lot the trader could not price leaves the whole pair unpriced,
        // and so do marks that are old, undated or from the future. What was
        // paid and what it pays do not come off the books, so they stay.
        let half = json!({"positions":[lot(json!(4.5)), lot(Value::Null)]});
        for unpriced in [row(&half, Some(100), 110), row(&priced, Some(100), 1001), row(&priced, None, 110), row(&priced, Some(111), 110)] {
            assert_eq!(unpriced["now_usd"], Value::Null);
            assert_eq!(unpriced["carry_left_usd"], Value::Null);
            assert_eq!(unpriced["apr_pct"], Value::Null);
            assert!(close(&unpriced["paid_usd"], 8.));
            assert!(close(&unpriced["par_usd"], 10.));
        }
    }

    #[test]
    fn carry_is_withheld_while_the_feeds_the_marks_were_priced_off_are_not_live() {
        let live = json!({"ts":100.5,"stale":{"kalshi-ws":false,"polymarket_us-ws":false}});
        assert_eq!(feeds_down(Some(&live), 110), None);
        // A feed the recorder does not name is not a live one.
        let quiet = json!({"ts":100.5,"stale":{"kalshi-ws":false,"polymarket_us-ws":true}});
        let unnamed = json!({"ts":100.5,"stale":{"polymarket_us-ws":false}});
        assert_eq!(feeds_down(Some(&quiet), 110).unwrap(), "the recorder reports polymarket_us-ws stale");
        assert_eq!(feeds_down(Some(&unnamed), 110).unwrap(), "the recorder reports kalshi-ws stale");
        assert_eq!(feeds_down(Some(&live), 131).unwrap(), "the recorder has been silent for 30s");
        assert_eq!(feeds_down(Some(&live), 130), None);
        for unreadable in [None, Some(&json!({"stale":{}}))] {
            assert_eq!(feeds_down(unreadable, 110).unwrap(), "the recorder's health file is unreadable");
        }

        let mut s = snapshot();
        holdings(&mut s, json!([{"market":"K", "quantity":"10"}]), json!([{"market":"P", "quantity":"-10"}]));
        let registry = registry("feeds", &[("xvus-test-outcome", "K", "P")]);
        let doc = json!({"totals":{"unpriced_positions":2},"positions":[{"relationship_id":"xvus-test-outcome",
            "qty":10,"cost_usd":8.0,"locked_profit_usd":2.0,"liq_value_usd":9.0,"forward_hold_apr":80.0}]});
        let marks = LotMarks { feeds_down: feeds_down(Some(&quiet), 110), ..lot_marks(&doc, Some(100)) };
        let map = build(s, None, Some(&registry), &marks, 110, true)["position_map"].clone();
        assert_eq!(map["lot_marks"]["feeds_down"], "the recorder reports polymarket_us-ws stale");
        assert_eq!(map["lot_marks"]["unpriced_positions"], 2);
        assert_eq!(map["matched"][0]["now_usd"], Value::Null);
        assert_eq!(map["matched"][0]["carry_left_usd"], Value::Null);
        assert_eq!(map["matched"][0]["apr_pct"], Value::Null);
        assert!(close(&map["matched"][0]["par_usd"], 10.));
    }

    #[test]
    fn a_market_two_relationships_share_is_matched_and_listed_once() {
        let mut s = snapshot();
        holdings(
            &mut s,
            json!([{"market":"K", "quantity":"10"}]),
            json!([{"market":"PA", "quantity":"-4"}, {"market":"PB", "quantity":"-3"}, {"market":"PC", "quantity":"-9"}]),
        );
        let mut registry = registry(
            "shared",
            &[("xvus-first", "K", "PA"), ("xvus-second", "K", "PB"), ("xvus-third", "K", "PC")],
        );
        registry.relationships[0].verdict = Some("equivalent".into());
        registry.relationships[1].verdict = Some("rejected".into());
        let map = build(s, None, Some(&registry), &LotMarks::default(), 110, true)["position_map"].clone();
        // Each match takes what the one before left of the shared leg: 10 = 4 + 3 + 3.
        let matched: Vec<_> = map["matched"].as_array().unwrap().iter().map(|m| (m["relationship_id"].as_str().unwrap(), m["qty"].as_f64().unwrap())).collect();
        assert_eq!(matched, [("xvus-first", 4.), ("xvus-second", 3.), ("xvus-third", 3.)]);
        // A pair the registry no longer vouches for says so.
        assert_eq!(map["matched"][0]["veto"], Value::Null);
        assert_eq!(map["matched"][1]["veto"], "rejected");
        // The shared leg is used up; only the last pair's other leg is left over.
        let u = map["unmatched"].as_array().unwrap();
        assert_eq!(u.len(), 1);
        assert_eq!((&u[0]["market"], &u[0]["relationship_id"]), (&json!("PC"), &json!("xvus-third")));
        assert_eq!((&u[0]["qty"], &u[0]["held_qty"]), (&json!(6.), &json!(9.)));
        assert_eq!(map["dust"], json!([]));
    }

    #[test]
    fn a_lot_the_venues_do_not_match_is_listed_and_counted_nowhere() {
        let mut s = snapshot();
        holdings(&mut s, json!([{"market":"K", "quantity":"0.47"}]), json!([{"market":"P", "quantity":"0.22"}]));
        let registry = registry("ledger-only", &[("xvus-test-outcome", "K", "P")]);
        let marks = lot_marks(
            &json!({"positions":[{"relationship_id":"xvus-test-outcome","qty":7,"cost_usd":6.53,
                "locked_profit_usd":0.47,"liq_value_usd":6.45,"forward_hold_apr":180.0}]}),
            Some(100),
        );
        let a = build(s, None, Some(&registry), &marks, 110, true);
        let map = &a["position_map"];
        assert_eq!(map["matched"], json!([]));
        assert_eq!(map["unmatched"], json!([]));
        assert_eq!(map["dust"].as_array().unwrap().len(), 2);
        assert_eq!(
            map["ledger_only"],
            json!([{"relationship_id":"xvus-test-outcome","label":"test-outcome","qty":7.,"cost_usd":6.53,"locked_profit_usd":0.47}])
        );
    }

    #[test]
    fn a_leg_mark_is_executable_only_from_a_fresh_book_in_a_live_snapshot() {
        let mut s = snapshot();
        s["at"] = json!(200);
        holdings(
            &mut s,
            json!([{"market":"K", "quantity":"-150", "value_usd":"58.5", "mark_updated_at":"live book at 280", "executable_mark_at":280}]),
            json!([{"market":"V", "quantity":"150", "value_usd":"96", "mark_updated_at":"2026-08-29T00:00:00Z"}]),
        );
        let fresh = |s: &Value, now: u64, alive: bool| -> Vec<Value> {
            build(s.clone(), None, None, &LotMarks::default(), now, alive)["position_map"]["unmatched"]
                .as_array()
                .unwrap()
                .iter()
                .map(|u| u["mark_fresh"].clone())
                .collect()
        };
        // A fresh account poll cannot turn a venue fallback value into an
        // executable quote. Both legs keep their value either way.
        assert_eq!(fresh(&s, 281, true), [json!(false), json!(true)]);
        let a = build(s.clone(), None, None, &LotMarks::default(), 281, true);
        assert_eq!(a["position_map"]["unmatched"][0]["value_usd"], 96.);
        assert_eq!(a["totals"]["equity_usd"], 105.);
        // A current mark still fails closed with a future timestamp, or once
        // the producer snapshot itself is stale or dead.
        assert_eq!(fresh(&s, 279, true), [json!(false), json!(false)]);
        assert_eq!(fresh(&s, 281, false), [json!(false), json!(false)]);
        assert_eq!(fresh(&s, 381, true), [json!(false), json!(false)]);
    }
}
