//! What both venues list for the families, read over HTTP or from a file.
//!
//! The raw pages are kept as the venues sent them ([`Pages`]), so a listing
//! can be saved, replayed, and cut into a test fixture; [`listing`] turns them
//! into the markets the planner reads.

use std::collections::BTreeMap;
use std::time::Duration;

use arb_venue::{HttpTransport, KalshiSigner, Transport};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::plan::{KalshiMarket, Listing, PmusMarket};
use crate::time::parse_z;

const KALSHI_REST: &str = "https://api.elections.kalshi.com/trade-api/v2";
const PMUS_GATEWAY: &str = "https://gateway.polymarket.us";
const PAGE: usize = 200;
/// A list still going after this many pages is an error: a truncated listing
/// reads exactly like a complete one.
const MAX_PAGES: usize = 25;

/// Raw `/events` pages: Kalshi's by series, PM-US's by tag.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Pages {
    pub kalshi: BTreeMap<String, Vec<Value>>,
    pub pmus: BTreeMap<String, Vec<Value>>,
}

fn text<'a>(v: &'a Value, field: &str, of: &str) -> Result<&'a str, String> {
    v[field].as_str().ok_or_else(|| format!("{of}: `{field}` is missing"))
}

fn kalshi_markets(page: &Value, out: &mut Vec<KalshiMarket>) -> Result<(), String> {
    let events = page["events"].as_array().ok_or("Kalshi page has no `events` list")?;
    for e in events {
        let event_ticker = text(e, "event_ticker", "a Kalshi event")?;
        let sources: Vec<String> = e["settlement_sources"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .filter_map(|s| s["url"].as_str().map(str::to_string))
            .collect();
        for m in e["markets"].as_array().map(Vec::as_slice).unwrap_or_default() {
            let ticker = text(m, "ticker", event_ticker)?;
            // The shard decides whether the account's cash can back an order,
            // so a listing that does not say is not one to add from.
            let exchange_index = m["exchange_index"]
                .as_i64()
                .or_else(|| e["exchange_index"].as_i64())
                .ok_or_else(|| format!("{ticker}: no exchange_index"))?;
            let close = text(m, "close_time", ticker)?;
            out.push(KalshiMarket {
                ticker: ticker.to_string(),
                event_ticker: event_ticker.to_string(),
                exchange_index,
                sources: sources.clone(),
                status: text(m, "status", ticker)?.to_string(),
                subtitle: m["subtitle"].as_str().unwrap_or("").to_string(),
                rules_primary: text(m, "rules_primary", ticker)?.to_string(),
                rules_secondary: m["rules_secondary"].as_str().unwrap_or("").to_string(),
                close_ts: parse_z(close).ok_or_else(|| format!("{ticker}: close_time {close:?}"))?,
            });
        }
    }
    Ok(())
}

fn pmus_markets(page: &Value, out: &mut Vec<PmusMarket>) -> Result<(), String> {
    let events = page["events"].as_array().ok_or("PM-US page has no `events` list")?;
    let open = |v: &Value| v["active"] == true && v["closed"] == false;
    for e in events {
        let event_slug = text(e, "slug", "a PM-US event")?;
        for m in e["markets"].as_array().map(Vec::as_slice).unwrap_or_default() {
            let slug = text(m, "slug", event_slug)?;
            out.push(PmusMarket {
                slug: slug.to_string(),
                event_slug: event_slug.to_string(),
                description: m["description"].as_str().unwrap_or("").to_string(),
                open: open(e) && open(m),
            });
        }
    }
    Ok(())
}

/// The markets in `pages`, and what could not be read. A series or tag with
/// one unreadable market is left out whole: a family is planned from a
/// complete listing or not at all, and the others are not held up by it.
pub fn listing(pages: &Pages) -> (Listing, Vec<String>) {
    let (mut out, mut errors) = (Listing::default(), Vec::new());
    for (series, ps) in &pages.kalshi {
        let mut markets = Vec::new();
        match ps.iter().try_for_each(|p| kalshi_markets(p, &mut markets)) {
            Ok(()) => drop(out.kalshi.insert(series.clone(), markets)),
            Err(e) => errors.push(format!("{series}: {e}")),
        }
    }
    for (tag, ps) in &pages.pmus {
        let mut markets = Vec::new();
        match ps.iter().try_for_each(|p| pmus_markets(p, &mut markets)) {
            Ok(()) => drop(out.pmus.insert(tag.clone(), markets)),
            Err(e) => errors.push(format!("PM-US tag {tag}: {e}")),
        }
    }
    (out, errors)
}

fn now_ms() -> u128 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0)
}

/// One GET, retried while the venue answers 429.
fn get(t: &HttpTransport, path: &str, query: &str, headers: &dyn Fn() -> Vec<(&'static str, String)>) -> Result<Value, String> {
    let mut last = String::new();
    for attempt in 0..4 {
        std::thread::sleep(Duration::from_millis(if attempt == 0 { 300 } else { 5_000 }));
        let r = t.send("GET", path, Some(query), &headers(), None).map_err(|e| format!("GET {path}: {e}"))?;
        if r.status == 200 {
            return serde_json::from_str(&r.body).map_err(|e| format!("GET {path}?{query}: unparseable body: {e}"));
        }
        last = format!("GET {path}?{query}: HTTP {} {}", r.status, r.body.chars().take(160).collect::<String>());
        if r.status != 429 {
            break;
        }
    }
    Err(last)
}

pub struct Fetcher {
    kalshi: HttpTransport,
    pmus: HttpTransport,
    signer: KalshiSigner,
}

impl Fetcher {
    /// Signed Kalshi reads: unsigned ones share a per-address budget that the
    /// recorder's own polling keeps close to empty.
    pub fn new(creds: &std::path::Path, key: &str) -> Result<Fetcher, String> {
        let secret = |name: String| {
            std::fs::read_to_string(creds.join(&name))
                .map(|s| s.trim().to_string())
                .map_err(|e| format!("{}: {e}", creds.join(&name).display()))
        };
        let id = secret(format!("{key}_api_key_id"))?;
        let pem = secret(format!("{key}_private_key.pem"))?;
        Ok(Fetcher {
            kalshi: HttpTransport::new(KALSHI_REST, 30).map_err(|e| e.to_string())?,
            pmus: HttpTransport::new(PMUS_GATEWAY, 60).map_err(|e| e.to_string())?,
            signer: KalshiSigner::from_pkcs8_pem(id, &pem).map_err(|e| e.to_string())?,
        })
    }

    /// Every open event of `series`, with its markets.
    pub fn kalshi(&self, series: &str) -> Result<Vec<Value>, String> {
        let path = "/trade-api/v2/events";
        let mut pages = Vec::new();
        let mut cursor = String::new();
        for _ in 0..MAX_PAGES {
            let mut q = format!("series_ticker={series}&status=open&with_nested_markets=true&limit={PAGE}");
            if !cursor.is_empty() {
                q.push_str(&format!("&cursor={cursor}"));
            }
            let page = get(&self.kalshi, path, &q, &|| self.signer.headers(&now_ms().to_string(), "GET", path))?;
            cursor = page["cursor"].as_str().unwrap_or("").to_string();
            pages.push(page);
            if cursor.is_empty() {
                return Ok(pages);
            }
        }
        Err(format!("{series}: cursor still live after {MAX_PAGES} pages"))
    }

    /// Every event under `tag` that PM-US has not closed, with its markets.
    pub fn pmus(&self, tag: &str) -> Result<Vec<Value>, String> {
        let mut pages = Vec::new();
        for n in 0..MAX_PAGES {
            let q = format!("tag_slug={tag}&closed=false&limit={PAGE}&offset={}", n * PAGE);
            let page = get(&self.pmus, "/v1/events", &q, &Vec::new)?;
            let got = page["events"].as_array().ok_or_else(|| format!("{tag}: page has no `events` list"))?.len();
            // Read on until a page comes back empty: a gateway that caps a page
            // below what was asked must not look like the end of the list. A
            // page that repeats the one before means it ignored the offset.
            let repeat = pages.last().is_some_and(|prev: &Value| prev["events"] == page["events"]);
            if got == 0 || repeat {
                return Ok(pages);
            }
            pages.push(page);
        }
        Err(format!("{tag}: still full pages after {MAX_PAGES}"))
    }
}
