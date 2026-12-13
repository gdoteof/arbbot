//! Kalshi feed — authed WS (read-only recorder key) with REST resync, or
//! credential-free REST polling. Transliteration of record/kalshi.py +
//! kalshi_ws_task/kalshi_poll_task with every quirk preserved:
//! - orderbook_delta carries a CHANGE (delta_fp), not a new total — running
//!   sizes are accumulated per (ticker, raw side, price) and the RESULTING
//!   total is emitted (KalshiWsBook).
//! - both yes_dollars and no_dollars ladders are BIDS; NO bid at q == YES
//!   ask at 1-q (scale-preserving).
//! - wire `seq` is per-SUBSCRIPTION (sid); a per-MARKET seq is synthesized
//!   for the shared BookBuilder (2026-07-20 incident).
//! - trades get their own `|tape` seq stream (traded-markets-die bug).

use crate::core::{
    dec_string, reconnect_forever, stall_reconnect_s, ws_url, Core, SeqCounter,
};
use crate::health::Liveness;
use crate::sign::KalshiSigner;
use anyhow::Result;
use arb_core::dec::Dec;
use arb_core::model::{now_local_ns, BookSide, Level, TakerSide, TapeEvent, Venue};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

pub const REST_BASE: &str = "https://api.elections.kalshi.com/trade-api/v2";
pub const WS_URL: &str = "wss://api.elections.kalshi.com/trade-api/ws/v2";
pub const WS_PATH: &str = "/trade-api/ws/v2";
/// Pause between the universe status poll's batch requests; see `statuses`.
const STATUS_BATCH_SPACING: Duration = Duration::from_secs(1);
/// How long the status poll waits before each re-ask of a failed batch; see
/// `statuses`.
const STATUS_BATCH_RETRY_WAITS: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(15)];

// ---------- normalization ----------

fn pair_levels(v: Option<&Value>) -> Vec<(String, String)> {
    v.and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|pq| {
                    let pq = pq.as_array()?;
                    Some((dec_string(pq.first()?)?, dec_string(pq.get(1)?)?))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// orderbook_fp -> YES-denominated snapshot; both ladders are bids.
pub fn normalize_orderbook(ticker: &str, fp: &Value, seq: u64) -> TapeEvent {
    let mut bids: Vec<Level> = pair_levels(fp.get("yes_dollars"))
        .into_iter()
        .filter(|(_, q)| Dec::parse(q).map(|d| d.is_positive()).unwrap_or(false))
        .map(|(p, q)| Level { price: p, size: q })
        .collect();
    let mut asks: Vec<Level> = pair_levels(fp.get("no_dollars"))
        .into_iter()
        .filter(|(_, q)| Dec::parse(q).map(|d| d.is_positive()).unwrap_or(false))
        .filter_map(|(p, q)| {
            Some(Level { price: Dec::parse(&p).ok()?.one_minus().to_string(), size: q })
        })
        .collect();
    bids.sort_by(|a, b| {
        Dec::parse(&b.price).unwrap_or(Dec::ZERO).cmp_num(&Dec::parse(&a.price).unwrap_or(Dec::ZERO))
    });
    asks.sort_by(|a, b| {
        Dec::parse(&a.price).unwrap_or(Dec::ZERO).cmp_num(&Dec::parse(&b.price).unwrap_or(Dec::ZERO))
    });
    TapeEvent::Snapshot {
        venue: Venue::Kalshi,
        market_id: ticker.to_owned(),
        bids,
        asks,
        seq,
        ts_local_ns: now_local_ns(),
        ts_venue: None,
    }
}

pub fn normalize_ws_trade(msg: &Value, seq: u64) -> Option<TapeEvent> {
    Some(TapeEvent::Trade {
        venue: Venue::Kalshi,
        market_id: msg.get("market_ticker")?.as_str()?.to_owned(),
        price: dec_string(msg.get("yes_price_dollars")?)?,
        size: dec_string(msg.get("count_fp")?)?,
        taker_side: Some(if msg.get("taker_side").and_then(Value::as_str) == Some("yes") {
            TakerSide::Buy
        } else {
            TakerSide::Sell
        }),
        seq,
        ts_local_ns: now_local_ns(),
        ts_venue: dec_string(msg.get("ts_ms").unwrap_or(&Value::String(String::new()))),
    })
}

/// Running-size accumulator translating Kalshi's change-deltas into
/// new-total YES-denominated deltas.
#[derive(Default)]
pub struct KalshiWsBook {
    /// ticker -> (side, price) -> total.
    sizes: HashMap<String, HashMap<(String, String), Dec>>,
}

impl KalshiWsBook {
    pub fn on_snapshot(&mut self, msg: &Value, seq: u64) -> Option<TapeEvent> {
        let ticker = msg.get("market_ticker")?.as_str()?.to_owned();
        let mut sizes = HashMap::new();
        let mut fp = serde_json::Map::new();
        for side in ["yes", "no"] {
            let ladder = msg
                .get(format!("{side}_dollars_fp"))
                .or_else(|| msg.get(format!("{side}_dollars")))
                .cloned()
                .unwrap_or(Value::Array(vec![]));
            for (p, q) in pair_levels(Some(&ladder)) {
                if let Ok(d) = Dec::parse(&q) {
                    sizes.insert((side.to_owned(), p), d);
                }
            }
            fp.insert(format!("{side}_dollars"), ladder);
        }
        self.sizes.insert(ticker.clone(), sizes);
        Some(normalize_orderbook(&ticker, &Value::Object(fp), seq))
    }

    /// A REST orderbook heals the accumulator, not just the published book.
    ///
    /// `sizes` is the only place a level's true total lives, and `on_snapshot`
    /// is its only reset — which the venue sends once per ticker per SESSION
    /// (kalshi-ws-snapshots-only-on-subscribe). So a REST refresh that went
    /// straight to `Core::on_event` handed truth to the BookBuilder and left
    /// `sizes` accumulating from a total the venue had already stopped agreeing
    /// with: the next delta on that level republished the poisoned running sum
    /// and undid the heal. Through this the same reset runs, and a change lost
    /// to a dropped frame survives one sweep instead of the whole session.
    ///
    /// Only the two ladders `normalize_orderbook` reads are carried over, so the
    /// event published here is exactly the one the REST path built for itself.
    pub fn on_rest_snapshot(&mut self, ticker: &str, fp: &Value, seq: u64) -> Option<TapeEvent> {
        self.on_snapshot(
            &json!({"market_ticker": ticker,
                    "yes_dollars": fp.get("yes_dollars").cloned().unwrap_or(Value::Array(vec![])),
                    "no_dollars": fp.get("no_dollars").cloned().unwrap_or(Value::Array(vec![]))}),
            seq,
        )
    }

    pub fn on_delta(&mut self, msg: &Value, seq: u64) -> Option<TapeEvent> {
        let ticker = msg.get("market_ticker")?.as_str()?.to_owned();
        let side = msg.get("side")?.as_str()?.to_owned();
        let price_str = dec_string(msg.get("price_dollars")?)?;
        let change = Dec::parse(&dec_string(msg.get("delta_fp")?)?).ok()?;
        let key = (side.clone(), price_str.clone());
        let sizes = self.sizes.entry(ticker.clone()).or_default();
        let old = sizes.get(&key).copied().unwrap_or(Dec::ZERO);
        let mut new_size = old.add(&change);
        if !new_size.is_positive() {
            new_size = Dec::ZERO;
            sizes.remove(&key);
        } else {
            sizes.insert(key, new_size);
        }
        let price = Dec::parse(&price_str).ok()?;
        let (yes_side, yes_price) = if side == "yes" {
            (BookSide::Bid, price_str)
        } else {
            (BookSide::Ask, price.one_minus().to_string())
        };
        Some(TapeEvent::Delta {
            venue: Venue::Kalshi,
            market_id: ticker,
            side: yes_side,
            price: yes_price,
            size: new_size.to_string(),
            seq,
            ts_local_ns: now_local_ns(),
            ts_venue: None,
        })
    }
}

// ---------- REST ----------

pub struct KalshiCatalog {
    pub client: reqwest::Client,
    pub base: String,
    /// Signs every request when there is a key. Unsigned requests draw on a
    /// public budget this host does not have to itself: on 2026-12-12 it
    /// refused 7 of 10 status batches a second apart, and 18 of 18 signed ones
    /// were answered.
    pub signer: Option<Arc<KalshiSigner>>,
}

impl KalshiCatalog {
    pub fn new(signer: Option<Arc<KalshiSigner>>) -> Self {
        Self {
            client: reqwest::Client::builder()
                // Under the 10s after which a feed counts as stale: the sweep
                // and the gap handler ask from inside the WS read loop.
                .timeout(Duration::from_secs(5))
                .build()
                .expect("reqwest client"),
            base: REST_BASE.to_owned(),
            signer,
        }
    }

    async fn get(&self, path: &str, query: &[(&str, &str)]) -> Result<Value> {
        let mut req = self.client.get(format!("{}{path}", self.base)).query(query).build()?;
        if let Some(signer) = &self.signer {
            let signed_path = req.url().path().to_owned();
            for (k, v) in signer.headers("GET", &signed_path) {
                req.headers_mut()
                    .insert(reqwest::header::HeaderName::from_bytes(k.as_bytes())?, v.parse()?);
            }
        }
        // Without the URL: a slice's names 100 tickers.
        async { self.client.execute(req).await?.error_for_status()?.json().await }
            .await
            .map_err(|e: reqwest::Error| e.without_url().into())
    }

    /// Raw `orderbook_fp` ladders. Deliberately NOT a ready-made `TapeEvent`:
    /// this call returned one for the credential-free poller, the WS paths
    /// reused it for their heals, and a heal that publishes without telling
    /// `KalshiWsBook` about it is the whole defect. Each caller now says what
    /// the snapshot means for its own state.
    pub async fn orderbook_fp(&self, ticker: &str) -> Result<Value> {
        let v = self.get(&format!("/markets/{ticker}/orderbook"), &[("depth", "0")]).await?;
        Ok(v.get("orderbook_fp").cloned().unwrap_or(Value::Object(Default::default())))
    }

    /// The same ladders for up to `RESNAP_BATCH` tickers, as (ticker, ladders).
    /// The venue charges it what it charges for one book.
    pub async fn orderbooks_fp(&self, tickers: &[&String]) -> Result<Vec<(String, Value)>> {
        let query: Vec<(&str, &str)> = tickers.iter().map(|t| ("tickers", t.as_str())).collect();
        let mut v = self.get("/markets/orderbooks", &query).await?;
        let Some(Value::Array(books)) = v.get_mut("orderbooks").map(Value::take) else {
            anyhow::bail!("no orderbooks in the answer");
        };
        Ok(books
            .into_iter()
            .filter_map(|mut b| {
                Some((b.get("ticker")?.as_str()?.to_owned(), b.get_mut("orderbook_fp")?.take()))
            })
            .collect())
    }

    /// Every ticker's status, in batches of 50 (for universe eviction).
    ///
    /// A failed batch costs its own 50 tickers, not the poll: one 429 used to
    /// abort the whole call, and the caller dropped the error, so a poll could
    /// fail for hours without a line saying so.
    ///
    /// Paced, and a failed batch is asked again after 5s and then 15s: each
    /// costs five times an ordinary request. The poll runs every 30 minutes and
    /// nothing waits on it, so the delay costs nothing.
    pub async fn statuses(&self, tickers: &[String]) -> StatusPoll {
        self.statuses_retrying(tickers, &STATUS_BATCH_RETRY_WAITS).await
    }

    async fn statuses_retrying(&self, tickers: &[String], retry_waits: &[Duration]) -> StatusPoll {
        let mut poll = StatusPoll::default();
        for (i, chunk) in tickers.chunks(50).enumerate() {
            if i > 0 {
                tokio::time::sleep(STATUS_BATCH_SPACING).await;
            }
            let mut answer = self.status_batch(chunk).await;
            for wait in retry_waits {
                if answer.is_ok() {
                    break;
                }
                tokio::time::sleep(*wait).await;
                answer = self.status_batch(chunk).await;
            }
            match answer {
                Ok(found) => poll.statuses.extend(found),
                Err(e) => {
                    poll.unanswered.extend(chunk.iter().cloned());
                    poll.errors.push(format!("{e:#}"));
                }
            }
        }
        poll
    }

    async fn status_batch(&self, chunk: &[String]) -> Result<HashMap<String, String>> {
        let v = self.get("/markets", &[("tickers", &chunk.join(","))]).await?;
        // An answer without the list says nothing about these tickers, and one
        // missing from the list is evicted.
        let Some(markets) = v.get("markets").and_then(Value::as_array) else {
            anyhow::bail!("no markets in the answer");
        };
        let mut out = HashMap::new();
        for m in markets {
            if let (Some(t), Some(s)) =
                (m.get("ticker").and_then(Value::as_str), m.get("status").and_then(Value::as_str))
            {
                out.insert(t.to_owned(), s.to_owned());
            }
        }
        Ok(out)
    }
}

/// One universe status poll.
#[derive(Debug, Default)]
pub struct StatusPoll {
    /// ticker -> status, for every ticker the venue listed.
    pub statuses: HashMap<String, String>,
    /// Tickers whose batch FAILED. The poll says nothing about them either way.
    pub unanswered: HashSet<String>,
    pub errors: Vec<String>,
}

/// Evict or restore each universe ticker on what one poll said about it.
///
/// Symmetric, and the symmetry is the point. Live is a WHITELIST of spellings,
/// so anything the venue invents evicts — which is the right way to fail, but
/// eviction also removes the market from the integrity sweep. Kalshi's
/// vocabulary is wider than the terminal states (`inactive` appears in this
/// repo's captured catalog on markets whose close time is years away), and the
/// whitelist needing BOTH "active" and "open" is evidence it has drifted
/// before. One-way, a single poll returning a spelling this list has not
/// learned would cost that market its heal cadence for the life of the process.
/// The restore costs one line and bounds that at one cycle.
///
/// A ticker its batch was asked about and the venue did NOT list is gone:
/// Kalshi purges old markets, and `/markets/{t}` then answers 404. Those were
/// never evicted, so the sweep asked for each of them every 300s and logged it
/// as a book that "did NOT refresh". If one does reappear, the restore above
/// takes it back. A ticker whose batch failed is left alone.
pub fn apply_status_poll(core: &Core, tickers: &[String], poll: &StatusPoll) {
    for t in tickers {
        if poll.unanswered.contains(t) {
            continue;
        }
        match poll.statuses.get(t).map(String::as_str) {
            Some("active" | "open" | "") => core.restore_book(Venue::Kalshi, t),
            Some(status) => core.evict_book(Venue::Kalshi, t, &format!("status {status:?}")),
            None => core.evict_book(Venue::Kalshi, t, "the venue no longer lists it"),
        }
    }
}

// ---------- tasks ----------

fn ws_subscribe_frame(tickers: &[String]) -> String {
    json!({"id": 1, "cmd": "subscribe",
           "params": {"channels": ["orderbook_delta", "trade"], "market_tickers": tickers}})
        .to_string()
}

/// The integrity sweep: every `RESNAP_TICK_S`, one REST request refreshes the
/// next `RESNAP_BATCH` books, the most the venue answers at once. It heals what
/// the gap handler cannot see, a change lost without a per-market desync. The
/// WS has no working equivalent: `action: get_snapshot` produced no snapshots.
///
/// The WS is not read while the request is out, and a change that reaches the
/// venue's answer first is then applied a second time on top of it. One request
/// keeps that window to a round trip, where asking book by book held it open
/// for the whole slice.
const RESNAP_BATCH: usize = 100;
/// 2,700 tickers are covered in nine minutes.
const RESNAP_TICK_S: u64 = 20;

/// One slice of the integrity sweep: `RESNAP_BATCH` tickers from `cursor`,
/// refreshed THROUGH `book` (see `on_rest_snapshot`). Returns how far to
/// advance the cursor — the FULL slice width, skipped tickers included, so a
/// closed market cannot shift the sweep's phase and cost the universe the
/// coverage guarantee `the_sweep_reaches_every_ticker` pins.
///
/// It walks the ticker list built at STARTUP, which is why it has to ask which
/// of those markets is still live. `main`'s universe maintainer evicts the
/// books of markets the venue no longer reports as active, precisely so the 30s
/// rebroadcast stops feeding the engine a frozen book — and from the moment
/// this sweep stopped being a no-op it re-fetched those same tickers within
/// 300s, republished them into the BookBuilder and undid the eviction. The
/// eviction was written against a sweep that did nothing.
async fn resnap_slice(
    core: &Core,
    book: &mut KalshiWsBook,
    mseq: &mut SeqCounter,
    catalog: &KalshiCatalog,
    tickers: &[String],
    cursor: usize,
) -> usize {
    let width = RESNAP_BATCH.min(tickers.len());
    let due: Vec<&String> = (0..width)
        .map(|i| &tickers[(cursor + i) % tickers.len()])
        .filter(|t| !core.is_evicted(Venue::Kalshi, t))
        .collect();
    if due.is_empty() {
        return width;
    }
    let (refreshed, why) = match catalog.orderbooks_fp(&due).await {
        Ok(books) => {
            for (t, fp) in &books {
                let s = mseq.next(t);
                if let Some(snap) = book.on_rest_snapshot(t, fp, s) {
                    core.on_event(&snap);
                }
            }
            (books.len(), "not in the answer".to_owned())
        }
        Err(e) => (0, format!("{e:#}")),
    };
    // A silent failure here is a book that keeps whatever state it was left in,
    // which is how one reached 74,082s old. The error says whether it was the
    // budget (429) or the network.
    if refreshed < due.len() {
        eprintln!(
            "[kalshi-ws] resnapshot slice: {}/{} books did NOT refresh; they wait for the next \
             cycle ({why})",
            due.len() - refreshed,
            due.len()
        );
    }
    width
}

/// One WS message: wire-seq bookkeeping, then the book or tape update. Returns
/// the ticker whose book needs a REST resnapshot, if the BookBuilder found a
/// per-market desync applying it.
///
/// Split out of the read loop so the gap branch below can be exercised without
/// a socket and a signing key.
fn on_ws_message(
    core: &Core,
    book: &mut KalshiWsBook,
    sid_seq: &mut HashMap<i64, i64>,
    mseq: &mut SeqCounter,
    m: &Value,
) -> Option<String> {
    let typ = m.get("type").and_then(Value::as_str).unwrap_or("");
    let sid = m.get("sid").and_then(Value::as_i64);
    let seq = m.get("seq").and_then(Value::as_i64);
    if matches!(typ, "orderbook_snapshot" | "orderbook_delta") {
        if let (Some(sid), Some(seq)) = (sid, seq) {
            // A gap in the wire sequence is NOT a reason to drop THIS message.
            //
            // `seq` counts messages on the SID, and one sid carries every
            // subscribed ticker, so a gap says "a message was lost somewhere in
            // the universe" and cannot say whose. The message in hand is
            // meanwhile intact: a valid `delta_fp` for a NAMED ticker. Take the
            // two cases and dropping it never wins. If that ticker is not the
            // one that lost a frame, its accumulator was CORRECT and the drop
            // is the only thing that puts an offset in it. If it is, the
            // accumulator is already short the lost change and applying leaves
            // it short by exactly that — while dropping makes it short by the
            // lost change PLUS this one. Skipping only ever added a second
            // offset to react to damage it could not locate.
            //
            // `delta_fp` is a CHANGE, so each one skipped is an offset that
            // lasts until the sweep heals that ticker: 0.93% of 64,553 sweep
            // comparisons over 7.6h of live tape disagreed with REST truth, 27
            // levels holding the SAME nonzero offset across >=3 consecutive
            // sweeps.
            //
            // Applying is also the PRECONDITION for the one per-market recovery
            // on this path — a narrower claim than "the gap triggers it", and
            // the narrower one is the true one. The seq that reaches
            // `apply_delta` is `SeqCounter::next(t)`, contiguous by
            // construction, and a wire gap loses its frame BEFORE this function
            // sees it, so no per-market hole exists and `GapDetected` cannot
            // fire here. What CAN fire is `NotSynced`: the delta names a market
            // with no book at all, which after a wire gap means the frame lost
            // was that market's subscribe-time SNAPSHOT. Applying it is what
            // rebuilds that market; skipping it left the market dark until the
            // sweep reached it. What the branch did instead was ask the WS for
            // `get_snapshot`, which the 2026-07-20 note below records as having
            // produced zero snapshots in practice.
            //
            // So there is nothing to do here but re-anchor, say it happened,
            // and leave the damage to the sweep that bounds it.
            if let Some(exp) = sid_seq.insert(sid, seq) {
                if typ == "orderbook_delta" && seq != exp + 1 {
                    eprintln!(
                        "[kalshi-ws] sid {sid} seq {exp} -> {seq}: a book message was lost; \
                         which ticker it belonged to is unknowable (seq is per-sid) and its \
                         running sizes are off until the next REST sweep heals it"
                    );
                }
            }
        }
    }
    let payload = m.get("msg").cloned().unwrap_or(Value::Object(Default::default()));
    match typ {
        "orderbook_snapshot" => {
            if let Some(t) = payload.get("market_ticker").and_then(Value::as_str) {
                let s = mseq.next(t);
                if let Some(ev) = book.on_snapshot(&payload, s) {
                    core.on_event(&ev);
                }
            }
        }
        "orderbook_delta" => {
            if let Some(t) = payload.get("market_ticker").and_then(Value::as_str) {
                let t = t.to_owned();
                let s = mseq.next(&t);
                if let Some(ev) = book.on_delta(&payload, s) {
                    if core.on_event(&ev).is_some() {
                        return Some(t);
                    }
                }
            }
        }
        "trade" => {
            if let Some(t) = payload.get("market_ticker").and_then(Value::as_str) {
                let s = mseq.next(&format!("{t}|tape"));
                if let Some(ev) = normalize_ws_trade(&payload, s) {
                    core.on_event(&ev);
                }
            }
        }
        _ => {}
    }
    None
}

pub async fn ws_task(
    core: Arc<Core>,
    liveness: Arc<Liveness>,
    tickers: Vec<String>,
    signer: Arc<KalshiSigner>,
    catalog: Arc<KalshiCatalog>,
) {
    reconnect_forever("kalshi-ws", || ws_session(&core, &liveness, &tickers, &signer, &catalog))
        .await
}

async fn ws_session(
    core: &Core,
    liveness: &Liveness,
    tickers: &[String],
    signer: &KalshiSigner,
    catalog: &KalshiCatalog,
) -> Result<()> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::Message;

    let mut req = ws_url("ARBBOT_WS_KALSHI", WS_URL).into_client_request()?;
    for (k, v) in signer.headers("GET", WS_PATH) {
        req.headers_mut().insert(
            reqwest::header::HeaderName::from_bytes(k.as_bytes())?,
            v.parse()?,
        );
    }
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await?;
    ws.send(Message::Text(ws_subscribe_frame(tickers))).await?;
    liveness.beat("kalshi-ws");

    let mut book = KalshiWsBook::default();
    let mut sid_seq: HashMap<i64, i64> = HashMap::new();
    let mut mseq = SeqCounter::default();
    let mut last_resnap = tokio::time::Instant::now();
    let mut last_frame = tokio::time::Instant::now();
    let mut resnap_cursor = 0usize;

    loop {
        // The integrity sweep. Gated on `tickers`, not `sid_seq`: a book that
        // never got a subscription confirmation is exactly the one that needs
        // refreshing, and keying off sids meant the markets in the worst shape
        // were the ones the sweep skipped. It refreshes THROUGH `book`, which is
        // what bounds the damage of a dropped delta — see `on_rest_snapshot`.
        if last_resnap.elapsed() > Duration::from_secs(RESNAP_TICK_S) && !tickers.is_empty() {
            let advance =
                resnap_slice(core, &mut book, &mut mseq, catalog, tickers, resnap_cursor).await;
            resnap_cursor = (resnap_cursor + advance) % tickers.len();
            last_resnap = tokio::time::Instant::now();
        }
        let frame = match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
            Err(_) => {
                // Deliberately NOT a liveness beat. Beating here made a dead
                // socket look healthy forever; the tracker must report what the
                // feed actually delivered.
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
        liveness.beat("kalshi-ws");
        let text = match frame {
            tokio_tungstenite::tungstenite::Message::Text(t) => t,
            tokio_tungstenite::tungstenite::Message::Binary(b) => String::from_utf8_lossy(&b).into_owned(),
            _ => continue,
        };
        let m: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if let Some(t) = on_ws_message(core, &mut book, &mut sid_seq, &mut mseq, &m) {
            // gap: REST snapshot resync (auth-free, proven — the WS
            // get_snapshot path produced zero snapshots in practice,
            // 2026-07-20)
            let s2 = mseq.next(&t);
            if let Ok(fp) = catalog.orderbook_fp(&t).await {
                if let Some(snap) = book.on_rest_snapshot(&t, &fp, s2) {
                    core.on_event(&snap);
                }
            }
        }
    }
}

pub async fn poll_task(
    core: Arc<Core>,
    liveness: Arc<Liveness>,
    tickers: Vec<String>,
    catalog: Arc<KalshiCatalog>,
    interval_s: f64,
) {
    let mut seq = SeqCounter::default();
    loop {
        for ticker in &tickers {
            let s = seq.next(ticker);
            // No accumulator on this path: REST totals ARE the book.
            match catalog.orderbook_fp(ticker).await {
                Ok(fp) => {
                    core.on_event(&normalize_orderbook(ticker, &fp, s));
                    liveness.beat("kalshi-rest");
                }
                Err(e) => {
                    eprintln!("[kalshi-poll] {ticker}: {e:#}");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
            tokio::time::sleep(Duration::from_secs_f64(
                interval_s / tickers.len().max(1) as f64,
            ))
            .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_core(tag: &str) -> (Core, std::path::PathBuf) {
        use arb_tape::broadcast::{Broadcaster, MAX_BUFFER};
        use arb_tape::writer::JsonlWriter;
        let dir = std::env::temp_dir().join(format!("arb-kalshi-{tag}-{}", std::process::id()));
        (Core::new(JsonlWriter::new(&dir).expect("writer"), Broadcaster::new(MAX_BUFFER)), dir)
    }

    /// The books as lines, for assertions.
    ///
    /// `Core::snapshot_lines()` was replaced by `with_snapshot_lines`, which
    /// hands the lines to a callback WHILE HOLDING the core lock — that is the
    /// whole point of #27, since capturing them and releasing the lock let a
    /// delta interleave and publish ahead of the snapshot it superseded. Tests
    /// only ever want the Vec, so they collect it here rather than each one
    /// spelling out a closure.
    fn snapshot_lines(core: &Core) -> Vec<String> {
        let mut out = Vec::new();
        core.with_snapshot_lines(&mut |lines| out = lines);
        out
    }

    /// A local `/markets/orderbooks` that answers every ticker asked for with
    /// the same book and records the requests it was sent.
    async fn stub_orderbook_endpoint() -> (KalshiCatalog, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let asked: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(vec![]));
        let http = TcpListener::bind("127.0.0.1:0").await.expect("bind http");
        let base = format!("http://{}", http.local_addr().expect("http addr"));
        {
            let asked = asked.clone();
            tokio::spawn(async move {
                while let Ok((mut s, _)) = http.accept().await {
                    let asked = asked.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 8192];
                        let n = s.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                        let books: Vec<Value> = asked_for(&req)
                            .iter()
                            .map(|t| json!({"ticker": t, "orderbook_fp":
                                {"yes_dollars": [["0.4300", "697.00"]], "no_dollars": []}}))
                            .collect();
                        asked.lock().expect("asked lock").push(req);
                        let body = json!({"orderbooks": books}).to_string();
                        let _ = s
                            .write_all(
                                format!(
                                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                                     content-length: {}\r\nconnection: close\r\n\r\n{body}",
                                    body.len()
                                )
                                .as_bytes(),
                            )
                            .await;
                    });
                }
            });
        }
        let catalog = KalshiCatalog {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("client"),
            base,
            signer: None,
        };
        (catalog, asked)
    }

    /// The tickers a recorded `/markets/orderbooks` request names.
    fn asked_for(req: &str) -> Vec<String> {
        let line = req.lines().next().unwrap_or("");
        assert!(line.contains("/markets/orderbooks?"), "{line}");
        line.split([' ', '?', '&'])
            .filter_map(|q| q.strip_prefix("tickers="))
            .map(str::to_owned)
            .collect()
    }

    /// A wire-seq gap must not cost a SECOND delta.
    ///
    /// `seq` is per-SID and one sid carries the whole universe, so the lost
    /// message and the message after it need not be the same market's — and
    /// when they are not, dropping the second one takes a CORRECT accumulator
    /// and puts a permanent offset in it, in addition to the one the gap
    /// already caused elsewhere. Here the frame lost at seq 3 is A's and the
    /// delta at seq 4 is B's: B's book was never wrong, and its change must
    /// land.
    #[test]
    fn a_wire_gap_does_not_discard_the_next_tickers_delta() {
        let (core, dir) = test_core("gap");
        let mut book = KalshiWsBook::default();
        let mut sid_seq: HashMap<i64, i64> = HashMap::new();
        let mut mseq = SeqCounter::default();
        for (t, seq) in [("A", 1), ("B", 2)] {
            let m = json!({"type": "orderbook_snapshot", "sid": 1, "seq": seq,
                           "msg": {"market_ticker": t,
                                   "yes_dollars_fp": [["0.4300", "697.00"]],
                                   "no_dollars_fp": [["0.5000", "600.00"]]}});
            assert_eq!(on_ws_message(&core, &mut book, &mut sid_seq, &mut mseq, &m), None);
        }
        let d = json!({"type": "orderbook_delta", "sid": 1, "seq": 4,
                       "msg": {"market_ticker": "B", "side": "yes",
                               "price_dollars": "0.4300", "delta_fp": "-100.00"}});
        assert_eq!(
            on_ws_message(&core, &mut book, &mut sid_seq, &mut mseq, &d),
            None,
            "a wire gap is not a per-market desync — there is nothing named to resnapshot"
        );
        let lines = snapshot_lines(&core);
        let b = lines.iter().find(|l| l.contains(r#""market_id":"B""#)).expect("B has a book");
        assert!(b.contains("597.00"), "B's change was discarded with A's gap: {b}");
        assert_eq!(core.gap_count(), 0, "a wire gap must not be reported as a per-market gap");
        // ...and the next message re-anchors rather than being read as a gap too.
        let d2 = json!({"type": "orderbook_delta", "sid": 1, "seq": 5,
                        "msg": {"market_ticker": "B", "side": "yes",
                                "price_dollars": "0.4300", "delta_fp": "-97.00"}});
        on_ws_message(&core, &mut book, &mut sid_seq, &mut mseq, &d2);
        let lines = snapshot_lines(&core);
        let b = lines.iter().find(|l| l.contains(r#""market_id":"B""#)).expect("B has a book");
        assert!(b.contains("500.00"), "the delta after the gapped one was discarded: {b}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An evicted book must not come back on the next sweep.
    ///
    /// The universe maintainer evicts a market the venue stopped reporting as
    /// active so the 30s rebroadcast stops shipping its frozen book to the
    /// engine. The sweep walks the STARTUP ticker list, so before this it
    /// re-fetched that market by REST within 300s and republished it — the
    /// eviction had a 30-second half-life.
    #[tokio::test]
    async fn the_sweep_does_not_resurrect_an_evicted_book() {
        let (catalog, asked) = stub_orderbook_endpoint().await;
        let (core, dir) = test_core("evict");
        let tickers: Vec<String> = ["A", "B", "C"].iter().map(|t| (*t).to_owned()).collect();
        let mut book = KalshiWsBook::default();
        let mut mseq = SeqCounter::default();

        // B was live, then the venue stopped calling it active
        let fp = json!({"yes_dollars": [["0.4300", "697.00"]], "no_dollars": []});
        core.on_event(&normalize_orderbook("B", &fp, mseq.next("B")));
        core.evict_book(Venue::Kalshi, "B", "status \"settled\"");

        let advance = resnap_slice(&core, &mut book, &mut mseq, &catalog, &tickers, 0).await;
        assert_eq!(advance, 3, "a skipped ticker still counts towards the slice");
        let books = snapshot_lines(&core).join("");
        assert!(
            !books.contains(r#""market_id":"B""#),
            "the sweep resurrected an evicted book: {books}"
        );
        assert_eq!(asked_for(&asked.lock().expect("asked lock")[0]), ["A", "C"]);
        // ...and it is still a sweep: the live tickers were refreshed.
        for t in ["A", "C"] {
            assert!(books.contains(&format!(r#""market_id":"{t}""#)), "{t} was never swept");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// ...and a market the venue calls live again must REJOIN the sweep.
    ///
    /// Leaving the sweep is the expensive half of eviction: the only heal left
    /// to a market outside it is the resnapshot a `NotSynced` delta triggers,
    /// so its bound stretches from one sweep to the universe poll's 1800s. The
    /// predicate that evicts is a whitelist of live spellings, and Kalshi's
    /// vocabulary is wider than the states that are terminal — `inactive`
    /// appears in this repo's captured catalog on a market whose close time is
    /// 2029 — so one poll returning an unlearned spelling must not cost that
    /// market its heal cadence for the life of the process.
    #[tokio::test]
    async fn a_market_the_venue_calls_live_again_returns_to_the_sweep() {
        let (catalog, asked) = stub_orderbook_endpoint().await;
        let (core, dir) = test_core("restore");
        let tickers: Vec<String> = vec!["B".to_owned()];
        let mut book = KalshiWsBook::default();
        let mut mseq = SeqCounter::default();

        core.evict_book(Venue::Kalshi, "B", "status \"inactive\"");
        resnap_slice(&core, &mut book, &mut mseq, &catalog, &tickers, 0).await;
        assert!(snapshot_lines(&core).is_empty(), "an evicted book must stay out of the sweep");

        // the next 1800s poll: the venue reports it active again
        core.restore_book(Venue::Kalshi, "B");
        resnap_slice(&core, &mut book, &mut mseq, &catalog, &tickers, 0).await;
        assert!(
            snapshot_lines(&core).iter().any(|l| l.contains(r#""market_id":"B""#)),
            "a market the venue calls live again never rejoined the sweep"
        );
        assert_eq!(asked.lock().expect("asked lock").len(), 1, "a slice with nothing due asks for nothing");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A ticker the venue has purged is asked about and simply not listed. It
    /// must leave the sweep like a settled one, and come back if it is listed
    /// live again. On 11-05, 13 registry tickers were in this state, each asked
    /// for every 300s and logged as a book that "did NOT refresh".
    #[test]
    fn a_ticker_the_venue_no_longer_lists_is_evicted_until_it_is_listed_live() {
        let (core, dir) = test_core("delisted");
        let tickers: Vec<String> = ["LIVE", "SETTLED", "GONE"].iter().map(|t| (*t).to_owned()).collect();
        let mut poll = StatusPoll::default();
        poll.statuses.insert("LIVE".into(), "active".into());
        poll.statuses.insert("SETTLED".into(), "finalized".into());
        apply_status_poll(&core, &tickers, &poll);
        assert!(!core.is_evicted(Venue::Kalshi, "LIVE"));
        assert!(core.is_evicted(Venue::Kalshi, "SETTLED"));
        assert!(core.is_evicted(Venue::Kalshi, "GONE"), "a ticker the venue no longer lists stays in the sweep");

        poll.statuses.insert("GONE".into(), "active".into());
        apply_status_poll(&core, &tickers, &poll);
        assert!(!core.is_evicted(Venue::Kalshi, "GONE"), "listed live again, it must rejoin the sweep");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// One failed batch used to abort the whole poll, and the caller dropped
    /// the error. Now it costs only its own tickers, which are neither evicted
    /// nor restored, and the other batches still act. A batch that fails and
    /// then answers on a re-ask counts as answered.
    #[tokio::test]
    async fn one_failed_status_batch_costs_only_its_own_tickers() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        // 51 tickers: T00..T49 fill the first batch of 50, FAIL is the second.
        let mut tickers: Vec<String> = (0..50).map(|i| format!("T{i:02}")).collect();
        tickers.push("FAIL".into());
        // The first batch's answer: T07 has settled and T08 is not listed.
        let markets: Vec<Value> = (0..50)
            .filter(|i| *i != 8)
            .map(|i| json!({"ticker": format!("T{i:02}"), "status": if i == 7 { "finalized" } else { "active" }}))
            .collect();
        let body = json!({"markets": markets, "cursor": ""}).to_string();

        // FAIL's batch answers 429, then twice without a list of markets; the
        // first batch answers 429 once.
        let (fail_asks, first_asks) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let http = TcpListener::bind("127.0.0.1:0").await.expect("bind http");
        let base = format!("http://{}", http.local_addr().expect("http addr"));
        let (fail_seen, first_seen) = (fail_asks.clone(), first_asks.clone());
        tokio::spawn(async move {
            while let Ok((mut s, _)) = http.accept().await {
                let body = body.clone();
                let (fail_seen, first_seen) = (fail_seen.clone(), first_seen.clone());
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = s.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let (seen, body) = if req.contains("FAIL") {
                        (&fail_seen, r#"{"error":{"code":"unavailable"}}"#)
                    } else {
                        (&first_seen, body.as_str())
                    };
                    let throttled = seen.fetch_add(1, Ordering::SeqCst) == 0;
                    let resp = if throttled {
                        "HTTP/1.1 429 Too Many Requests\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string()
                    } else {
                        format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                             content-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    };
                    let _ = s.write_all(resp.as_bytes()).await;
                });
            }
        });
        let catalog = KalshiCatalog {
            client: reqwest::Client::builder().timeout(Duration::from_secs(5)).build().expect("client"),
            base,
            signer: None,
        };

        let poll = catalog.statuses_retrying(&tickers, &[Duration::from_millis(1); 2]).await;
        assert_eq!(first_asks.load(Ordering::SeqCst), 2, "the first batch answered on its first re-ask");
        assert_eq!(fail_asks.load(Ordering::SeqCst), 3, "asked once, then once per retry wait");
        assert_eq!(poll.errors.len(), 1, "exactly the second batch failed: {:?}", poll.errors);
        assert_eq!(poll.unanswered, ["FAIL".to_string()].into_iter().collect());
        assert_eq!(poll.statuses.len(), 49, "the first batch's answer survives the second's failure");

        let (core, dir) = test_core("batch");
        apply_status_poll(&core, &tickers, &poll);
        assert!(core.is_evicted(Venue::Kalshi, "T07"), "settled");
        assert!(core.is_evicted(Venue::Kalshi, "T08"), "no longer listed");
        assert!(!core.is_evicted(Venue::Kalshi, "T00"));
        assert!(!core.is_evicted(Venue::Kalshi, "FAIL"), "a failed batch is no statement about its tickers");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delta_accumulates_changes_into_totals() {
        let mut b = KalshiWsBook::default();
        let snap = json!({"market_ticker": "T",
                          "yes_dollars_fp": [["0.4300", "697.00"]],
                          "no_dollars_fp": [["0.5000", "600.00"]]});
        let ev = b.on_snapshot(&snap, 1).unwrap();
        match &ev {
            TapeEvent::Snapshot { bids, asks, .. } => {
                assert_eq!(bids[0].price, "0.4300");
                assert_eq!(asks[0].price, "0.5000"); // 1 - 0.5000
                assert_eq!(asks[0].size, "600.00");
            }
            _ => panic!(),
        }
        // change of -100 on the yes ladder -> new total 597.00
        let d = json!({"market_ticker": "T", "side": "yes",
                       "price_dollars": "0.4300", "delta_fp": "-100.00"});
        match b.on_delta(&d, 2).unwrap() {
            TapeEvent::Delta { side, price, size, .. } => {
                assert_eq!(side, BookSide::Bid);
                assert_eq!(price, "0.4300");
                assert_eq!(size, "597.00");
            }
            _ => panic!(),
        }
        // NO-side change maps to YES ask at 1-q
        let d2 = json!({"market_ticker": "T", "side": "no",
                        "price_dollars": "0.5000", "delta_fp": "-600.00"});
        match b.on_delta(&d2, 3).unwrap() {
            TapeEvent::Delta { side, price, size, .. } => {
                assert_eq!(side, BookSide::Ask);
                assert_eq!(price, "0.5000");
                assert_eq!(size, "0"); // clamped, level removed
            }
            _ => panic!(),
        }
    }

    /// A change lost to a dropped frame must not outlive the sweep.
    ///
    /// `delta_fp` is a CHANGE, so `sizes` is the only record of a level's true
    /// total and one missed frame offsets it forever: the wire seq is per-sid
    /// over all ~191 tickers, so the gap handler cannot even name the ticker
    /// whose change it lost, and the venue re-snapshots only on subscribe. The
    /// offset is invisible to `crossing()` — an inflated bid SIZE does not
    /// invert the touch — and surfaces as depth that is not there when the maker
    /// clip or a take-take walks the book, so the fill comes back short and the
    /// cross-venue leg is left naked. Periodic REST truth is the only thing that
    /// ends it, and only if it reaches the accumulator.
    #[test]
    fn a_rest_heal_ends_a_dropped_delta() {
        let mut b = KalshiWsBook::default();
        b.on_snapshot(
            &json!({"market_ticker": "T",
                    "yes_dollars_fp": [["0.4300", "697.00"]],
                    "no_dollars_fp": [["0.5000", "600.00"]]}),
            1,
        );
        // The venue takes 100 off the yes level (697 -> 597) and we never see
        // that frame. `sizes` still says 697.00; nothing in the feed disagrees.
        // The sweep pulls REST truth for the ticker.
        let fp = json!({"yes_dollars": [["0.4300", "597.00"]],
                        "no_dollars": [["0.5000", "600.00"]]});
        match b.on_rest_snapshot("T", &fp, 2).unwrap() {
            TapeEvent::Snapshot { bids, .. } => assert_eq!(bids[0].size, "597.00"),
            _ => panic!(),
        }
        // The next change lands on venue truth: 597 - 97 = 500. When the sweep
        // published without telling the accumulator, this one delta undid the
        // heal and republished 697 - 97 = 600 — phantom depth, permanently.
        let d = json!({"market_ticker": "T", "side": "yes",
                       "price_dollars": "0.4300", "delta_fp": "-97.00"});
        match b.on_delta(&d, 3).unwrap() {
            TapeEvent::Delta { size, .. } => {
                assert_eq!(size, "500.00", "the accumulator kept the change it had lost")
            }
            _ => panic!(),
        }
    }

    /// Healing must not change what the sweep PUBLISHES. The REST path's own
    /// event is the reference; `on_rest_snapshot` only adds the reset behind it.
    #[test]
    fn a_healed_snapshot_publishes_what_the_rest_path_published() {
        let fp = json!({"yes_dollars": [["0.4100", "10.00"], ["0.4300", "597.00"]],
                        "no_dollars": [["0.5000", "600.00"]]});
        let mut b = KalshiWsBook::default();
        match (normalize_orderbook("T", &fp, 7), b.on_rest_snapshot("T", &fp, 7).unwrap()) {
            (
                TapeEvent::Snapshot { market_id: m1, bids: b1, asks: a1, seq: s1, .. },
                TapeEvent::Snapshot { market_id: m2, bids: b2, asks: a2, seq: s2, .. },
            ) => assert_eq!((m1, b1, a1, s1), (m2, b2, a2, s2)),
            _ => panic!(),
        }
    }

    /// Every ticker is reached, remainder included, at no more than the venue's
    /// 100 a request.
    #[tokio::test]
    async fn the_sweep_reaches_every_ticker() {
        let (catalog, asked) = stub_orderbook_endpoint().await;
        let (core, dir) = test_core("sweep");
        let tickers: Vec<String> = (0..250).map(|i| format!("T{i:03}")).collect();
        let (mut book, mut mseq, mut cursor) = (KalshiWsBook::default(), SeqCounter::default(), 0);
        for _ in 0..3 {
            cursor += resnap_slice(&core, &mut book, &mut mseq, &catalog, &tickers, cursor).await;
            cursor %= tickers.len();
        }
        assert_eq!(snapshot_lines(&core).len(), 250);
        assert_eq!(cursor, 50, "the next cycle carries on where this one stopped");
        for r in asked.lock().expect("asked lock").iter() {
            assert_eq!(asked_for(r).len(), 100);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn delta(ticker: &str, seq: i64, change: &str) -> Value {
        json!({"type": "orderbook_delta", "sid": 1, "seq": seq,
               "msg": {"market_ticker": ticker, "side": "yes",
                       "price_dollars": "0.4300", "delta_fp": change}})
    }

    /// The sweep heals the running totals and not only the published book: the
    /// change after it lands on the venue's 697, not on the stale 650.
    #[tokio::test]
    async fn a_change_after_the_sweep_lands_on_what_the_sweep_read() {
        let (catalog, _) = stub_orderbook_endpoint().await;
        let (core, dir) = test_core("heal");
        let (mut book, mut mseq) = (KalshiWsBook::default(), SeqCounter::default());
        let fp = json!({"yes_dollars": [["0.4300", "650.00"]], "no_dollars": []});
        core.on_event(&book.on_rest_snapshot("A", &fp, mseq.next("A")).expect("snapshot"));
        resnap_slice(&core, &mut book, &mut mseq, &catalog, &["A".to_owned()], 0).await;
        on_ws_message(&core, &mut book, &mut HashMap::new(), &mut mseq, &delta("A", 1, "-97.00"));
        let books = snapshot_lines(&core).join("");
        assert!(books.contains("600.00"), "{books}");
        assert_eq!(core.gap_count(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A refused slice leaves its books as they were, does not hold up the rest
    /// of the sweep, and leaves no hole in the sequence for the next change.
    #[tokio::test]
    async fn a_refused_slice_changes_no_book_and_moves_on() {
        let (core, dir) = test_core("refused");
        let tickers: Vec<String> = vec!["A".to_owned()];
        let (mut book, mut mseq) = (KalshiWsBook::default(), SeqCounter::default());
        let fp = json!({"yes_dollars": [["0.4300", "697.00"]], "no_dollars": []});
        core.on_event(&book.on_rest_snapshot("A", &fp, mseq.next("A")).expect("snapshot"));
        let mut catalog = KalshiCatalog::new(None);
        catalog.base = "http://127.0.0.1:1".into();
        let advance = resnap_slice(&core, &mut book, &mut mseq, &catalog, &tickers, 0).await;
        assert_eq!(advance, 1);
        assert!(snapshot_lines(&core).join("").contains("697.00"));
        on_ws_message(&core, &mut book, &mut HashMap::new(), &mut mseq, &delta("A", 1, "-97.00"));
        let books = snapshot_lines(&core).join("");
        assert!(books.contains("600.00"), "{books}");
        assert_eq!(core.gap_count(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The signature covers the path as sent, without the query.
    #[tokio::test]
    async fn a_request_is_signed_when_there_is_a_key() {
        use rsa::pkcs8::EncodePrivateKey;
        use rsa::signature::Verifier;
        let (mut catalog, asked) = stub_orderbook_endpoint().await;
        let key = rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048).expect("key");
        let pem = key.to_pkcs8_pem(Default::default()).expect("pem");
        catalog.base += "/trade-api/v2";
        catalog.signer = Some(Arc::new(KalshiSigner::new("kid".into(), pem.as_bytes()).expect("signer")));
        catalog.orderbooks_fp(&[&"A".to_owned()]).await.expect("answered");
        let req = asked.lock().expect("asked lock")[0].clone();
        let header = |name: &str| {
            let line = req.lines().find(|l| l.to_lowercase().starts_with(name)).expect("header");
            line.split_once(": ").expect("value").1.to_owned()
        };
        assert_eq!(header("kalshi-access-key"), "kid");
        let sig = base64::Engine::decode(
            &base64::engine::general_purpose::STANDARD, header("kalshi-access-signature")).expect("b64");
        let msg = format!("{}GET/trade-api/v2/markets/orderbooks", header("kalshi-access-timestamp"));
        rsa::pss::VerifyingKey::<sha2::Sha256>::new(key.to_public_key())
            .verify(msg.as_bytes(), &rsa::pss::Signature::try_from(sig.as_slice()).expect("sig"))
            .expect("signature covers timestamp + GET + path");
    }

    /// Ticket #58 landed on PM-US, but the hole was in the helper all three
    /// feeds share, so this is the same assertion on the venue that has never
    /// exercised it. Nothing downstream of `normalize_ws_trade` re-parses
    /// either field — the level ladders get a `Dec::parse` filter, a trade gets
    /// none — so a `count_fp` that stops being a scalar would go to the tape
    /// verbatim and re-serialize byte-identically forever.
    #[test]
    fn a_composite_where_a_decimal_belongs_drops_the_trade() {
        let msg = json!({"market_ticker": "T", "yes_price_dollars": "0.4300",
                         "count_fp": {"currency": "USD", "value": "3.00"},
                         "taker_side": "yes", "ts_ms": 1700000000123i64});
        assert!(
            normalize_ws_trade(&msg, 1).is_none(),
            "a trade whose count is not a decimal must not reach the tape at all"
        );
    }
}
