//! Polymarket US (QCX DCM) feed — authed market-data WS (MARKET_DATA is a
//! self-contained full-book snapshot; no delta/seq reconstruction) with
//! chunked 150-slug subscriptions, or credential-free REST polling.
//! Transliteration of record/polymarket_us.py + the recorder tasks.

use crate::core::{
    dec_string, reconnect_forever, sorted_levels, stall_reconnect_s, ws_url, Core, SeqCounter,
};
use crate::health::Liveness;
use crate::sign::PmusSigner;
use anyhow::Result;
use arb_core::model::{now_local_ns, Level, TakerSide, TapeEvent, Venue};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

pub const GATEWAY_BASE: &str = "https://gateway.polymarket.us/v1";
pub const WS_MARKETS_URL: &str = "wss://api.polymarket.us/v1/ws/markets";
pub const WS_MARKETS_PATH: &str = "/v1/ws/markets";
/// One PM-US market-data socket streams books for its first 750 subscribed
/// markets and silently ignores the rest: they get one `[pmus-seed]` REST snapshot and
/// never move again. Measured, not documented — exactly 750 distinct markets
/// on the tape on 09-21 and 09-26 against 1,689 subscribed, and the 09-24 boot
/// logged "939 of 1689 … have no book after 45s". Order therefore decides who
/// is live; see `registry_first`.
///
/// The cap is per CONNECTION, not per key or account: on 11-29 a second key
/// streamed 750 markets on one socket and 300 more on another while the
/// recorder's own socket held 750. See `shards`.
pub const WS_MARKET_CAP: usize = 750;

/// Split the subscription over enough sockets that no registry market is past a
/// cap. Every socket but the last carries exactly `WS_MARKET_CAP`; the last
/// takes all that is left, tag tail included. `slugs` is registry-first.
pub fn shards(slugs: &[String], registry_len: usize) -> Vec<Vec<String>> {
    let sockets = registry_len.div_ceil(WS_MARKET_CAP).max(1);
    let (full, last) = slugs.split_at((sockets - 1) * WS_MARKET_CAP);
    full.chunks(WS_MARKET_CAP)
        .chain(std::iter::once(last))
        .map(<[String]>::to_vec)
        .collect()
}

/// Registry markets first, then the tag listing's remainder in its own order.
/// Before this the registry extras were APPENDED, i.e. past the cap by
/// construction, and the tag listing's order decided the rest: 53 registry
/// markets (all of Brazil, France and Heisman) sat frozen for up to 8 days
/// while the engine quoted against the stale snapshot.
pub fn registry_first(registry: &[String], tagged: &[String]) -> Vec<String> {
    let reg: std::collections::HashSet<&str> = registry.iter().map(String::as_str).collect();
    registry
        .iter()
        .chain(tagged.iter().filter(|s| !reg.contains(s.as_str())))
        .cloned()
        .collect()
}

/// Registry markets split by what the tag listing says: `(subscribe, closed)`.
///
/// `registry_first` puts every registry market ahead of the cap, so a resolved
/// one held a streaming slot from a live market for as long as the registry
/// named it. On 11-05, 137 of the 373 registry markets the listing reported
/// closed were subscribed anyway. A market the listing does not return stays in
/// `subscribe`: no metadata is not evidence that it closed.
pub fn drop_closed(registry: &[String], listed: &[PmusMarket]) -> (Vec<String>, Vec<String>) {
    let closed: std::collections::HashSet<&str> =
        listed.iter().filter(|m| m.closed).map(|m| m.slug.as_str()).collect();
    registry.iter().cloned().partition(|s| !closed.contains(s.as_str()))
}

/// Unwrap PM-US's money type, `{"currency":"USD","value":"5.0000"}`.
///
/// The `currency` label travels with the WRAPPER, not with the meaning: the
/// venue reuses the same type for a price (dollars) and for a trade's
/// `quantity` (CONTRACTS — see `trade_size_is_the_contract_count_inside_the_
/// money_wrapper`, which settles it against the book depth the print consumes).
/// Reading `currency` as the unit is the trap this helper exists to keep in one
/// place.
///
/// A field that arrives BARE is taken as-is, which is the same spelling the
/// venue already uses for a book level's `qty` in this very feed. A field that
/// is an object without `value` is a shape nobody has seen: `dec_string`
/// refuses it and says so.
fn money_value(v: &Value) -> Option<String> {
    dec_string(v.get("value").unwrap_or(v))
}

fn levels(raw: Option<&Value>, descending: bool) -> Vec<Level> {
    sorted_levels(raw, descending, |l| {
        Some((money_value(l.get("px")?)?, dec_string(l.get("qty")?)?))
    })
}

pub fn normalize_book(slug: &str, md: &Value, seq: u64) -> TapeEvent {
    TapeEvent::Snapshot {
        venue: Venue::PolymarketUs,
        market_id: slug.to_owned(),
        bids: levels(md.get("bids"), true),
        asks: levels(md.get("offers"), false), // ask side = "offers"
        seq,
        ts_local_ns: now_local_ns(),
        ts_venue: dec_string(md.get("transactTime").unwrap_or(&Value::String(String::new()))),
    }
}

fn parse_ws_message(msg: &Value, seq: &mut SeqCounter) -> Vec<TapeEvent> {
    if let Some(md) = msg.get("marketData") {
        let slug = md.get("marketSlug").and_then(Value::as_str).unwrap_or("").to_owned();
        let s = seq.next(&slug);
        return vec![normalize_book(&slug, md, s)];
    }
    if let Some(t) = msg.get("trade") {
        let slug = t.get("marketSlug").and_then(Value::as_str).unwrap_or("").to_owned();
        let taker = t
            .get("taker")
            .and_then(|x| x.get("intent"))
            .and_then(Value::as_str)
            .unwrap_or("");
        // BOTH legs are money-wrapped, and `size` is a contract count despite
        // the wrapper's `"currency":"USD"` — see `money_value`. Resolved before
        // the sequence number is taken, so a frame we cannot read does not also
        // spend a seq.
        //
        // All-or-nothing on the COMPOSITE case, which is ticket #58's: an
        // absent or unreadable leg costs the whole trade, where
        // `unwrap_or_default` used to write `price: ""` — a lie of the same
        // kind as a stringified object. It is NOT all-or-nothing on an explicit
        // JSON `null`: `dec_string` maps null to `Some("")` (that arm is what
        // keeps this change inert for the fields that legitimately arrive
        // absent), so `{"currency":"USD","value":null}` still writes a trade
        // with an empty price. Unchanged from before this fix, so not a
        // regression, and no such payload has ever been seen on four full
        // tapes — but it is a hole, not a guarantee, and saying otherwise here
        // would claim more than the code does.
        let (Some(price), Some(size)) =
            (t.get("price").and_then(money_value), t.get("quantity").and_then(money_value))
        else {
            return vec![];
        };
        let s = seq.next(&format!("{slug}|tape"));
        return vec![TapeEvent::Trade {
            venue: Venue::PolymarketUs,
            market_id: slug,
            price,
            size,
            taker_side: Some(if taker.contains("BUY") { TakerSide::Buy } else { TakerSide::Sell }),
            seq: s,
            ts_local_ns: now_local_ns(),
            ts_venue: dec_string(t.get("tradeTime").unwrap_or(&Value::String(String::new()))),
        }];
    }
    vec![] // heartbeat/error/lite ignored
}

// ---------- REST ----------

pub struct PmusCatalog {
    client: reqwest::Client,
    base: String,
}

pub struct PmusMarket {
    pub slug: String,
    pub closed: bool,
}

impl PmusCatalog {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .build()
                .expect("reqwest client"),
            base: GATEWAY_BASE.to_owned(),
        }
    }

    pub async fn markets_by_tags(&self, tags: &[String]) -> Result<Vec<PmusMarket>> {
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for tag in tags {
            let r = self
                .client
                .get(format!("{}/events", self.base))
                .query(&[("tag_slug", tag.as_str()), ("limit", "200")])
                .send()
                .await?
                .error_for_status()?;
            let v: Value = r.json().await?;
            for e in v.get("events").and_then(Value::as_array).unwrap_or(&vec![]) {
                for m in e.get("markets").and_then(Value::as_array).unwrap_or(&vec![]) {
                    if let Some(slug) = m.get("slug").and_then(Value::as_str) {
                        if seen.insert(slug.to_owned()) {
                            out.push(PmusMarket {
                                slug: slug.to_owned(),
                                closed: m.get("closed").and_then(Value::as_bool).unwrap_or(false),
                            });
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    pub async fn book(&self, slug: &str, seq: u64) -> Result<TapeEvent> {
        let r = self
            .client
            .get(format!("{}/markets/{slug}/book", self.base))
            .send()
            .await?
            .error_for_status()?;
        let v: Value = r.json().await?;
        let md = v.get("marketData").cloned().unwrap_or(Value::Object(Default::default()));
        Ok(normalize_book(slug, &md, seq))
    }
}

// ---------- tasks ----------

/// How long to let the WS deliver its own snapshots before REST-seeding the
/// rest. On a fresh connect NOTHING has a book, so seeding immediately would
/// spend a request on all 1110 markets instead of the ~360 that never tick.
const SEED_SETTLE_S: u64 = 45;

/// Pause between seed requests. ~360 markets at 100ms is ~36s, on a public
/// credential-free endpoint, once per WS session. Deliberately serial: this
/// shares an API budget with the armed engine and has 429'd before.
const SEED_SPACING_MS: u64 = 100;

/// REST-fetch a book for every subscribed market the recorder has none for.
///
/// Runs ONCE per WS session — startup and reconnect — and never on a timer.
/// REST is the recovery path here, not the steady-state one: after this pass
/// the market's book is maintained by the WS like any other, and a market that
/// never ticks keeps the seeded book rather than having no book at all.
///
/// Without it the recorder's book set is "whatever traded since connect", which
/// is what left every france-pres-27 leg unpriceable while `mark_positions.py`,
/// which fetches per-market over REST, priced all 25 rows of the same portfolio.
async fn seed_missing_books(core: &Core, catalog: &PmusCatalog, slugs: &[String]) {
    tokio::time::sleep(Duration::from_secs(SEED_SETTLE_S)).await;
    let missing: Vec<&String> = slugs
        .iter()
        .filter(|s| !core.has_book(arb_core::model::Venue::PolymarketUs, s))
        .collect();
    if missing.is_empty() {
        return;
    }
    println!(
        "[pmus-seed] {} of {} subscribed market(s) have no book after {}s — REST-seeding",
        missing.len(),
        slugs.len(),
        SEED_SETTLE_S
    );
    let mut seq = SeqCounter::default();
    let (mut ok, mut failed) = (0usize, 0usize);
    for slug in missing {
        match catalog.book(slug, seq.next(slug)).await {
            Ok(snap) => {
                core.on_event(&snap);
                ok += 1;
            }
            // Not fatal and not retried: a slug the catalog no longer answers
            // for is a market that closed, which is the common case here.
            Err(e) => {
                if failed < 5 {
                    eprintln!("[pmus-seed] {slug}: {e:#}");
                }
                failed += 1;
            }
        }
        tokio::time::sleep(Duration::from_millis(SEED_SPACING_MS)).await;
    }
    println!("[pmus-seed] seeded {ok} book(s), {failed} unavailable");
}

/// One socket of the PM-US feed. `conn` names it to `Liveness`.
pub async fn ws_task(
    core: Arc<Core>,
    liveness: Arc<Liveness>,
    slugs: Vec<String>,
    signer: PmusSigner,
    catalog: Arc<PmusCatalog>,
    conn: String,
) {
    let signer = Arc::new(signer);
    // Keeps a flapping socket from stacking seed passes on top of each other.
    let seeding = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let tag = conn.replacen("polymarket_us-ws", "pmus-ws", 1);
    reconnect_forever(&tag, || {
        // One seed pass per session: a reconnect starts a new session and a new
        // pass, which is the "failure recovery" half of the seeding contract.
        let (core, catalog, slugs) = (core.clone(), catalog.clone(), slugs.clone());
        let (liveness, signer) = (liveness.clone(), signer.clone());
        let (seeding, conn) = (seeding.clone(), conn.clone());
        async move {
            use std::sync::atomic::Ordering::SeqCst;
            // SPAWNED, not selected. `tokio::select!` CANCELS the losing
            // branch, so pairing the seed against the session meant that the
            // moment the seed finished its arm won, dropped `ws_session`, and
            // closed the socket — then parked on `pending()` so
            // `reconnect_forever` never saw an error to reconnect from. PM-US
            // went stale with no log line and the armed engine pulled quotes.
            // Caught live 2026-07-31 16:15, ~90 seconds after it shipped.
            //
            // The seed must simply run beside the read loop and end on its own.
            if seeding.compare_exchange(false, true, SeqCst, SeqCst).is_ok() {
                let (c, cat, sl) = (core.clone(), catalog.clone(), slugs.clone());
                tokio::spawn(async move {
                    seed_missing_books(&c, &cat, &sl).await;
                    seeding.store(false, SeqCst);
                });
            }
            ws_session(&core, &liveness, &slugs, &signer, &conn).await
        }
    })
    .await
}

async fn ws_session(
    core: &Core,
    liveness: &Liveness,
    slugs: &[String],
    signer: &PmusSigner,
    conn: &str,
) -> Result<()> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::Message;

    // The signed headers below are computed over the compiled-in WS_MARKETS_PATH,
    // not over this URL, so the override cannot disturb auth.
    let mut req = ws_url("ARBBOT_WS_PMUS", WS_MARKETS_URL).into_client_request()?;
    for (k, v) in signer.headers("GET", WS_MARKETS_PATH) {
        req.headers_mut().insert(
            reqwest::header::HeaderName::from_bytes(k.as_bytes())?,
            v.parse()?,
        );
    }
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await?;
    // chunked subscriptions: unknown venue-side caps on marketSlugs per
    // request — several smaller subscriptions avoid silent partial coverage.
    // Ids carry the socket's name: every socket shares one key.
    for (i, chunk) in slugs.chunks(150).enumerate() {
        let base = format!("{conn}:{}", i * 150);
        let sub = |req_id: String, sub_type: &str| {
            json!({"subscribe": {"requestId": req_id, "subscriptionType": sub_type,
                                  "marketSlugs": chunk}})
            .to_string()
        };
        ws.send(Message::Text(sub(format!("book{base}"), "SUBSCRIPTION_TYPE_MARKET_DATA"))).await?;
        ws.send(Message::Text(sub(format!("tape{base}"), "SUBSCRIPTION_TYPE_TRADE"))).await?;
    }
    // The venue answers a subscription with a book per market. Until the first
    // one arrives the socket is not live: one that is open but ignored, or
    // accepted and closed again every few seconds, would otherwise beat on its
    // heartbeats while its markets freeze.
    let mut streaming = false;
    let mut seq = SeqCounter::default();
    let mut last_frame = tokio::time::Instant::now();
    loop {
        let frame = match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
            Err(_) => {
                // Deliberately NOT a liveness beat — see STALL_RECONNECT_S.
                if last_frame.elapsed() > Duration::from_secs(stall_reconnect_s()) {
                    anyhow::bail!(
                        "no frame in {}s — socket is half-open, reconnecting", stall_reconnect_s()
                    );
                }
                continue;
            }
            Ok(None) => anyhow::bail!("ws closed"),
            Ok(Some(f)) => f?,
        };
        last_frame = tokio::time::Instant::now();
        if streaming {
            liveness.beat(conn);
        }
        let text = match frame {
            tokio_tungstenite::tungstenite::Message::Text(t) => t,
            tokio_tungstenite::tungstenite::Message::Binary(b) => String::from_utf8_lossy(&b).into_owned(),
            _ => continue,
        };
        if let Ok(msg) = serde_json::from_str::<Value>(&text) {
            if !streaming && msg.get("marketData").is_some() {
                streaming = true;
                liveness.beat(conn);
            }
            for ev in parse_ws_message(&msg, &mut seq) {
                core.on_event(&ev);
            }
        }
    }
}

pub async fn poll_task(
    core: Arc<Core>,
    liveness: Arc<Liveness>,
    slugs: Vec<String>,
    catalog: Arc<PmusCatalog>,
    interval_s: f64,
) {
    let mut seq = SeqCounter::default();
    loop {
        for slug in &slugs {
            match catalog.book(slug, seq.next(slug)).await {
                Ok(snap) => {
                    core.on_event(&snap);
                    liveness.beat("polymarket_us-rest");
                }
                Err(e) => {
                    eprintln!("[pmus-poll] {slug}: {e:#}");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
            tokio::time::sleep(Duration::from_secs_f64(interval_s / slugs.len().max(1) as f64))
                .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn market_data_becomes_snapshot_with_offers_as_asks() {
        let md = json!({"marketSlug": "s-1",
                        "bids": [{"px": {"value": "0.6300"}, "qty": "33072.3800"},
                                 {"px": {"value": "0.6200"}, "qty": "0"}],
                        "offers": [{"px": {"value": "0.6600"}, "qty": "5.0000"}],
                        "transactTime": "2026-07-23T01:02:03.123456789Z"});
        let mut seq = SeqCounter::default();
        let evs = parse_ws_message(&json!({"marketData": md}), &mut seq);
        match &evs[0] {
            TapeEvent::Snapshot { bids, asks, ts_venue, .. } => {
                assert_eq!(bids.len(), 1); // zero-size filtered
                assert_eq!(bids[0].price, "0.6300");
                assert_eq!(asks[0].price, "0.6600");
                assert_eq!(ts_venue.as_deref(), Some("2026-07-23T01:02:03.123456789Z"));
            }
            _ => panic!(),
        }
    }

    #[test]
    fn trade_takes_tape_seq_stream() {
        let mut seq = SeqCounter::default();
        let t = json!({"trade": {"marketSlug": "s-1", "price": {"value": "0.55", "currency": "USD"},
                                  "quantity": {"value": "12.0000", "currency": "USD"},
                                  "taker": {"intent": "INTENT_BUY_LONG"},
                                  "tradeTime": "2026-07-23T02:03:04Z"}});
        match &parse_ws_message(&t, &mut seq)[0] {
            TapeEvent::Trade { taker_side, seq, .. } => {
                assert_eq!(*taker_side, Some(TakerSide::Buy));
                assert_eq!(*seq, 1); // independent |tape stream
            }
            _ => panic!(),
        }
    }

    /// PROVENANCE, because this test's whole subject is not claiming more than
    /// you have. RECORDED, byte for byte, from the 2026-07-29 tape line for this
    /// market: `marketSlug`, `tradeTime`, `price`'s value, and `quantity` —
    /// the entire wrapper verbatim, since that stringified object is precisely
    /// what the defect wrote into `size`. RECONSTRUCTED: `price`'s wrapper (the
    /// recorder already unwrapped `price` before writing, so the tape holds
    /// `"0.2800"` and the wrapper around it is known from the call site, not
    /// from the recording), and `taker.intent`, which the tape NEVER stores —
    /// it keeps only the derived `taker_side`. `BUY_SHORT` is DERIVED, not
    /// observed: the tape says `taker_side: "buy"`, so the intent contained
    /// "BUY" and was not `SELL_LONG`; the book below says the aggressor
    /// consumed the resting BID; and hitting a resting YES bid is
    /// `ORDER_INTENT_BUY_SHORT` (`docs/venue-quirks.md`,
    /// `pmus-intent-buy-short`). Neither field is load-bearing for the
    /// assertion, which is exactly why an invented value could sit here
    /// unnoticed.
    ///
    /// UNITS. `quantity` arrives inside the venue's generic money wrapper —
    /// `{"currency":"USD","value":"5.0000"}` — and the `currency: USD` label is
    /// the whole trap, because it reads as "these are dollars". It is not: it
    /// belongs to the WRAPPER, not to the meaning.
    ///
    /// The book settles it by ATTRIBUTION, not by adjacency. PM-US stamps the
    /// post-trade snapshot's `transactTime` byte-identically to the trade's
    /// `tradeTime`, so the snapshot carrying this print's consequence is
    /// IDENTIFIED rather than merely next to it:
    /// `2026-07-29T01:56:27.328744187Z` appears on exactly one snapshot for
    /// this market. The resting bid at 0.2800 holds 240.0000 across the five
    /// snapshots before it, and reads 235.0000 on it and after — consumed by
    /// EXACTLY the printed `value`. Nothing else can account for the move:
    /// this is the ONLY trade on this market all day, so no interleaving is
    /// possible. Book sizes are contracts (`qty` is the bare decimal the venue
    /// also takes as a bare integer `quantity` on `POST /v1/orders`), so the
    /// printed value is contracts. USD notional would have had to remove
    /// 5.0000/0.28 = 17.86 from that level, and it did not.
    ///
    /// Not a one-off. Sweeping the same tape for every print whose post-trade
    /// snapshot is identified this way: thousands match contracts and **zero**
    /// match notional. The exact count moves with how you treat prints sharing
    /// one snapshot (3,113 by the sweep in this PR's transcript); the zero does
    /// not. A non-integral `value` is NOT evidence against contracts either —
    /// PM-US positions are genuinely fractional, and 1,899 of those matches
    /// carry a fractional size (`51.4800`, `1.0500`) agreeing to the cent with
    /// an equally fractional level.
    #[test]
    fn trade_size_is_the_contract_count_inside_the_money_wrapper() {
        let mut seq = SeqCounter::default();
        let t = json!({"trade": {
            "marketSlug": "ewc-pres-bra-2026-10-04-flabol",
            "price": {"currency": "USD", "value": "0.2800"},
            "quantity": {"currency": "USD", "value": "5.0000"},
            "taker": {"intent": "ORDER_INTENT_BUY_SHORT"},
            "tradeTime": "2026-07-29T01:56:27.328744187Z"}});
        match &parse_ws_message(&t, &mut seq)[0] {
            TapeEvent::Trade { price, size, .. } => {
                assert_eq!(price, "0.2800");
                assert_eq!(size, "5.0000", "size must be the contract count, not the wrapper");
            }
            _ => panic!(),
        }
    }

    /// A shape nobody anticipated must COST us the event, not be laundered into
    /// a decimal-shaped string.
    ///
    /// The money wrapper without its `value` stands in for any future venue
    /// change. Before this was fixed the whole object went into `size` as
    /// `"{\"currency\":\"USD\"}"` and then round-tripped `serde_json` and
    /// `arb-recorder --parse-check` untouched, because both only ask whether the
    /// string survives re-serialization — and a string that was already a string
    /// when it arrived always does.
    #[test]
    fn a_trade_field_of_an_unknown_shape_is_dropped_not_stringified() {
        let mut seq = SeqCounter::default();
        let t = json!({"trade": {
            "marketSlug": "s-1",
            "price": {"currency": "USD", "value": "0.2800"},
            "quantity": {"currency": "USD"},
            "taker": {"intent": "ORDER_INTENT_BUY_LONG"},
            "tradeTime": "2026-07-29T01:56:27Z"}});
        assert!(
            parse_ws_message(&t, &mut seq).is_empty(),
            "a trade whose quantity is not a decimal must not reach the tape at all"
        );
    }

    /// The same exposure one call site over: `quantity` was never special, the
    /// silent `to_string()` under it was.
    ///
    /// A level's SIZE happens to be safe already — `sorted_levels` runs
    /// `Dec::parse` over it and a stringified object does not parse, so the
    /// level is dropped. Nothing checks the PRICE. A composite there survived
    /// into `Level.price` verbatim, and the sort reads it back as `Dec::ZERO`
    /// (`sorted_levels`' `unwrap_or`).
    ///
    /// Where that lands is NOT symmetric, and the benign-sounding half is the
    /// bid half. Bids sort descending, so a `Dec::ZERO` price goes to the far
    /// end and reads as a deep quote. Asks sort ASCENDING (`sorted_levels`'
    /// other branch), so the same bad level sorts to `asks[0]` — the BEST
    /// OFFER, the top of book the engine prices off.
    ///
    /// What actually saves us is downstream and is not the sort at all:
    /// `book.rs`'s `px` parses that same price back to `Dec::ZERO`, so
    /// `crossing()` sees bid >= ask and reports the book CROSSED, and every
    /// consumer filters crossed books out (`scan.rs`, `hedge.rs`,
    /// `quoter.rs`). The corrupt book is refused rather than priced. That is
    /// the safe outcome, but it is safety by a corruption check catching a
    /// poisoned top of book — not by the bad level being harmless.
    ///
    /// That accidental, ASYMMETRIC half-protection is exactly why this is fixed
    /// in `dec_string` and not at the `quantity` call site.
    #[test]
    fn a_book_level_of_an_unknown_shape_is_dropped_not_stringified() {
        let md = json!({"marketSlug": "s-1",
                        "bids": [{"px": {"value": {"amount": "0.6300"}}, "qty": "42.0000"},
                                 {"px": {"value": "0.6200"}, "qty": "17.0000"}],
                        "offers": [],
                        "transactTime": "2026-07-23T01:02:03.123456789Z"});
        let mut seq = SeqCounter::default();
        match &parse_ws_message(&json!({"marketData": md}), &mut seq)[0] {
            TapeEvent::Snapshot { bids, .. } => {
                assert_eq!(bids.len(), 1, "the composite-price level must be dropped");
                assert_eq!(bids[0].price, "0.6200");
            }
            _ => panic!(),
        }
    }

    #[test]
    fn registry_markets_are_subscribed_before_the_cap() {
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        // 800 tag-listed markets, one of which is also a registry leg, and one
        // registry leg the listing never returns (the 09-24 shape, scaled).
        let mut tagged: Vec<String> = (0..800).map(|i| format!("tag-{i}")).collect();
        tagged[790] = "reg-listed".into();
        let registry = s(&["reg-listed", "reg-untagged"]);
        let out = registry_first(&registry, &tagged);
        assert_eq!(&out[..2], &registry[..], "registry first, in registry order");
        assert_eq!(out.len(), 801, "each market exactly once");
        assert_eq!(out.iter().filter(|x| *x == "reg-listed").count(), 1);
        assert_eq!(out[2], "tag-0", "tag remainder keeps the listing's order");
        assert!(out[..WS_MARKET_CAP].iter().any(|x| x == "reg-untagged"));
    }

    /// A socket that answers with heartbeats but no book is not live, and one
    /// book makes it so.
    #[tokio::test]
    async fn a_socket_beats_only_once_its_books_arrive() {
        use arb_tape::broadcast::{Broadcaster, MAX_BUFFER};
        use arb_tape::writer::JsonlWriter;
        use tokio_tungstenite::tungstenite::Message;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        std::env::set_var("ARBBOT_WS_PMUS", format!("ws://{}", listener.local_addr().expect("addr")));
        let (send_book, mut book_wanted) = tokio::sync::mpsc::channel::<()>(1);
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("handshake");
            loop {
                tokio::select! {
                    Some(()) = book_wanted.recv() => {
                        let md = json!({"marketData": {"marketSlug": "m-1", "bids": [], "offers": []}});
                        ws.send(Message::Text(md.to_string())).await.expect("book");
                    }
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {
                        ws.send(Message::Text(r#"{"heartbeat":{}}"#.into())).await.expect("heartbeat");
                    }
                }
            }
        });
        let dir = std::env::temp_dir().join(format!("arb-pmus-beat-{}", std::process::id()));
        let core = Arc::new(Core::new(JsonlWriter::new(&dir).expect("writer"), Broadcaster::new(MAX_BUFFER)));
        let liveness = Arc::new(Liveness::new(30.0));
        liveness.expect("v-ws");
        let signer = PmusSigner::new("kid".into(), &base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD, [7u8; 32])).expect("signer");
        let (c, l) = (core.clone(), liveness.clone());
        tokio::spawn(async move { ws_session(&c, &l, &["m-1".to_string()], &signer, "v-ws").await });

        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(liveness.check().get("v-ws"), None, "heartbeats alone must not make the socket live");
        send_book.send(()).await.expect("ask for a book");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(liveness.check().get("v-ws"), Some(&false));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn every_registry_market_gets_a_socket_with_room_for_it() {
        let slugs: Vec<String> = (0..2500).map(|i| format!("m-{i}")).collect();
        for (registry_len, sockets) in [(0, 1), (750, 1), (751, 2), (1500, 2), (1600, 3)] {
            let out = shards(&slugs, registry_len);
            assert_eq!(out.len(), sockets, "registry_len={registry_len}");
            assert_eq!(out.concat(), slugs, "each market on exactly one socket, order kept");
            assert!(out[..sockets - 1].iter().all(|s| s.len() == WS_MARKET_CAP));
            assert!(registry_len <= sockets * WS_MARKET_CAP, "a registry market is past its cap");
        }
    }

    #[test]
    fn a_registry_market_the_listing_reports_closed_takes_no_slot() {
        let m = |slug: &str, closed| PmusMarket { slug: slug.into(), closed };
        let listed = [m("reg-resolved", true), m("reg-live", false), m("tag-closed", true)];
        let registry: Vec<String> =
            ["reg-resolved", "reg-live", "reg-unlisted"].iter().map(|s| s.to_string()).collect();
        let (open, closed) = drop_closed(&registry, &listed);
        assert_eq!(closed, vec!["reg-resolved"]);
        assert_eq!(open, vec!["reg-live", "reg-unlisted"], "unlisted is not closed; order kept");

        let tagged = vec!["reg-live".to_string(), "tag-live".to_string()];
        let out = registry_first(&open, &tagged);
        assert_eq!(out, vec!["reg-live", "reg-unlisted", "tag-live"]);
    }
}
