//! Venue truth for fills on the PM-US maker orders this process rests.
//!
//! The private ORDER stream (`fills::pmus_fill_feed`) is the fast path, and it
//! can fall behind without dropping. On 2026-11-29 it served a backlog 35 min
//! to 1 h 45 min old, and each reconnect began far behind again. A maker that
//! filled in the gap was cancelled on its next reprice (PM-US acks a cancel of
//! a filled order as a success), so nothing restated the fill before a restart
//! discarded the id that would have attributed it. The leg went naked.
//!
//! Every PM-US maker the executor placed is settled from one of:
//!   * the stream's CANCELED execution, which carries the final count;
//!   * once the venue accepts its cancel and that frame has not come within
//!     [`STREAM_WAIT`], a read of the order's terminal cumulative fill;
//!   * on a listing of open orders, the fills on those still resting, plus a
//!     terminal read for any that left the book without a cancel of ours.
//!
//! The listing runs every [`STALE_POLL`] while
//! `fills::pmus_order_stream_stale()` and every [`BACKSTOP_POLL`] otherwise,
//! and once each time the stream connects: it does not replay what it missed,
//! and the venue closes it about hourly.
//!
//! What it finds goes to the engine as an ordinary `fill` event on the venue's
//! id, the shape the stream emits. The fill ledger takes cumulative counts, so
//! whichever report comes first mints the hedge and the other is a no-op.
//!
//! COST. Both reads are order-path priority, unmetered by the local bucket,
//! because a refused read here is a fill nobody hedges. They share the
//! account's venue budget with places and cancels instead:
//!   * one GET per cancel the stream did not settle, at most one every
//!     [`READ_GAP`]: cancels leave 20 to a request, so without the stream a
//!     burst of them comes due together;
//!   * one listing per poll, at 0.2/s while the stream is stale. A quiet
//!     account reads as stale too, because nothing new has arrived.
//!
//! PM-US documents 25 requests a second from one address and refuses far
//! fewer. From 11-30 to 12-12 a ten-second window of under 80 requests never
//! drew a 429, one of 110 to 119 drew one 43% of the time. The gap keeps these
//! reads and the executor's 8 a second near 100. They run one at a time on this
//! task, never on the executor's loop.

use crate::feed::FeedMsg;
use crate::sink::OrderSink;
use arb_core::clock::now_ns;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::Sender;

/// Listing interval while the stream cannot be trusted.
const STALE_POLL: Duration = Duration::from_secs(5);
/// Listing interval while it can. It catches a fill whose frame was lost
/// outright, and retires orders that filled without being cancelled.
const BACKSTOP_POLL: Duration = Duration::from_secs(60);
/// Pause after each terminal read.
const READ_GAP: Duration = Duration::from_millis(500);
/// How long a current stream has to settle a cancel before it is read.
const STREAM_WAIT: Duration = Duration::from_secs(2);
/// An order acked this recently may not be on the open-orders list yet.
const LIST_GRACE: Duration = Duration::from_secs(10);
/// Seconds between the reads of one round: eight reads over about three
/// minutes.
const READ_WAITS_S: [u64; 7] = [1, 2, 5, 10, 30, 60, 60];
/// A round the venue never answered is followed by another after this pause,
/// up to `UNREAD_ROUNDS` rounds; then the order is given up on, loudly.
const ROUND_PAUSE: Duration = Duration::from_secs(600);
const UNREAD_ROUNDS: u32 = 3;
/// After this many listings left out an order the venue says is still
/// working, its absence from a listing stops being read as news. The listing
/// reads one page and its pagination has never been captured.
const LISTING_MISSES: u32 = 2;
/// Reads one listing may start for orders missing from it, so a listing that
/// drops many orders at once costs a few reads per round, not a burst.
const GONE_READS_PER_LISTING: usize = 5;

static REPORTED: AtomicU64 = AtomicU64::new(0);
static UNVERIFIED: AtomicU64 = AtomicU64::new(0);
static LIST_FAILURES: AtomicU64 = AtomicU64::new(0);

/// Fill events this task sent the engine. Most restate what the stream already
/// said; the engine's `pmus_fills_recovered` counts the ones it had not.
pub fn reported() -> u64 {
    REPORTED.load(Ordering::Relaxed)
}

/// Orders the venue never answered for, over every round. Must stay 0: each is
/// a maker whose fills, if any, nothing will ever report.
pub fn unverified() -> u64 {
    UNVERIFIED.load(Ordering::Relaxed)
}

/// Open-order listings the venue did not answer.
pub fn list_failures() -> u64 {
    LIST_FAILURES.load(Ordering::Relaxed)
}

struct Watched {
    market: String,
    acked: Instant,
    /// The highest cumulative count already sent to the engine.
    reported: i64,
    /// The highest cumulative count the stream has shown.
    streamed: i64,
    read: Option<Pending>,
    /// Read rounds the venue never answered.
    unread_rounds: u32,
    /// Listings that left it out while the venue said it was working.
    listing_misses: u32,
}

/// A terminal read owed for one order.
struct Pending {
    due: Instant,
    tries: usize,
    /// The venue accepted our cancel. Otherwise the order went missing from a
    /// listing, which can also mean the listing lagged the order.
    cancelled: bool,
}

/// A fill the venue reports that the engine has not been told about by us.
#[derive(Debug, PartialEq, Eq)]
pub struct Found {
    pub venue_order_id: String,
    pub market: String,
    pub cum: i64,
}

/// The process's one watch: the PM-US executor writes to it, and the ORDER
/// stream settles what it can.
pub fn shared() -> &'static Arc<MakerFills> {
    static SHARED: std::sync::OnceLock<Arc<MakerFills>> = std::sync::OnceLock::new();
    SHARED.get_or_init(Arc::default)
}

#[derive(Default)]
pub struct MakerFills {
    orders: Mutex<BTreeMap<String, Watched>>,
    wake: tokio::sync::Notify,
    relist: AtomicBool,
}

impl MakerFills {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Watched>> {
        self.orders.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The venue took a maker of ours and named it.
    pub fn on_ack(&self, venue_order_id: &str, market: &str, now: Instant) {
        self.lock().entry(venue_order_id.to_string()).or_insert(Watched {
            market: market.to_string(),
            acked: now,
            reported: 0,
            streamed: 0,
            read: None,
            unread_rounds: 0,
            listing_misses: 0,
        });
    }

    /// The venue accepted our cancel of it. That says nothing about whether
    /// it filled first, so read it: now, or once a current stream has had its
    /// chance to say.
    pub fn on_cancelled(&self, venue_order_id: &str, now: Instant) {
        let wait = if crate::fills::pmus_order_stream_stale() { Duration::ZERO } else { STREAM_WAIT };
        self.read_at(venue_order_id, now + wait);
    }

    fn read_at(&self, venue_order_id: &str, due: Instant) {
        if let Some(w) = self.lock().get_mut(venue_order_id) {
            w.read = Some(Pending { due, tries: 0, cancelled: true });
            self.wake.notify_one();
        }
    }

    /// List the open orders now, whatever the interval says.
    pub fn relist(&self) {
        self.relist.store(true, Ordering::Relaxed);
        self.wake.notify_one();
    }

    pub fn take_relist(&self) -> bool {
        self.relist.swap(false, Ordering::Relaxed)
    }

    /// The stream says the order has filled `cum` in all.
    pub fn on_fill_frame(&self, venue_order_id: &str, cum: i64) {
        if let Some(w) = self.lock().get_mut(venue_order_id) {
            w.streamed = w.streamed.max(cum);
        }
    }

    /// The stream says the order is cancelled, `cum` contracts filled in all.
    /// Nothing is left to read, unless the stream has already shown more.
    pub fn on_cancel_frame(&self, venue_order_id: &str, cum: i64) -> Option<Found> {
        let mut g = self.lock();
        let streamed = g.get(venue_order_id)?.streamed;
        if cum < streamed {
            eprintln!(
                "[fills] ### polymarket_us order {venue_order_id}: its CANCELED frame counts \
                 {cum} filled, an earlier frame counted {streamed}. Reading the order instead."
            );
            return None;
        }
        self.settle(&mut g, venue_order_id, cum)
    }

    /// Stop watching an order whose final count is known.
    fn settle(&self, orders: &mut BTreeMap<String, Watched>, id: &str, cum: i64) -> Option<Found> {
        let w = orders.remove(id)?;
        (cum > w.reported).then(|| Found { venue_order_id: id.to_string(), market: w.market, cum })
    }

    /// Orders owed a read by now.
    fn due(&self, now: Instant) -> Vec<String> {
        self.lock()
            .iter()
            .filter(|(_, w)| w.read.as_ref().is_some_and(|p| p.due <= now))
            .map(|(id, _)| id.clone())
            .collect()
    }

    fn next_due(&self) -> Option<Instant> {
        self.lock().values().filter_map(|w| w.read.as_ref().map(|p| p.due)).min()
    }

    /// Whether any order is resting as far as this task knows.
    fn needs_listing(&self) -> bool {
        self.lock().values().any(|w| w.read.is_none())
    }

    /// What one terminal read said. `Ok(None)` is "still working".
    fn on_terminal(
        &self,
        venue_order_id: &str,
        answer: Result<Option<i64>, String>,
        now: Instant,
    ) -> Option<Found> {
        let mut g = self.lock();
        let w = g.get_mut(venue_order_id)?;
        let p = w.read.as_mut()?;
        let working = match answer {
            Ok(Some(cum)) => return self.settle(&mut g, venue_order_id, cum),
            // It never left the book: the listing that missed it lagged, or
            // reads only one page.
            Ok(None) if !p.cancelled => {
                w.read = None;
                w.listing_misses += 1;
                if w.listing_misses == LISTING_MISSES {
                    eprintln!(
                        "[fills] polymarket_us order {venue_order_id} on {} is working but \
                         {LISTING_MISSES} open-order listings left it out. Its absence is no \
                         longer read; its cancel still is.",
                        w.market
                    );
                }
                return None;
            }
            Ok(None) => None,
            Err(e) => Some(e),
        };
        p.tries += 1;
        if let Some(&s) = READ_WAITS_S.get(p.tries - 1) {
            p.due = now + Duration::from_secs(s);
            return None;
        }
        match working {
            // The venue says it is still on the book after accepting our
            // cancel. That is an answer: watch it as resting again.
            None => {
                w.read = None;
                eprintln!(
                    "[fills] ### polymarket_us order {venue_order_id} on {}: the venue \
                     accepted its cancel but still reports it WORKING after {} reads. \
                     Watching it as resting. CHECK THE VENUE.",
                    w.market,
                    READ_WAITS_S.len() + 1
                );
            }
            Some(why) => {
                w.unread_rounds += 1;
                if w.unread_rounds < UNREAD_ROUNDS {
                    p.tries = 0;
                    p.due = now + ROUND_PAUSE;
                    return None;
                }
                let w = g.remove(venue_order_id)?;
                UNVERIFIED.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "[fills] ### polymarket_us order {venue_order_id} on {}: {} reads over \
                     {UNREAD_ROUNDS} rounds could not settle what it filled ({why}). If it \
                     filled, NOTHING will report it now. CHECK THE VENUE. \
                     pmus_maker_fills_unverified={}",
                    w.market,
                    (READ_WAITS_S.len() + 1) * UNREAD_ROUNDS as usize,
                    unverified()
                );
            }
        }
        None
    }

    /// What one open-orders listing said, keyed by venue id.
    fn on_listing(&self, rows: &BTreeMap<String, Option<i64>>, now: Instant) -> Vec<Found> {
        let mut out = Vec::new();
        let mut gone_reads = 0;
        for (id, w) in self.lock().iter_mut().filter(|(_, w)| w.read.is_none()) {
            match rows.get(id) {
                Some(Some(cum)) if *cum > w.reported => {
                    w.reported = *cum;
                    out.push(Found {
                        venue_order_id: id.clone(),
                        market: w.market.clone(),
                        cum: *cum,
                    });
                }
                Some(_) => {}
                // Off the book without a cancel of ours: filled, or swept.
                None if now.saturating_duration_since(w.acked) >= LIST_GRACE
                    && w.listing_misses < LISTING_MISSES
                    && gone_reads < GONE_READS_PER_LISTING =>
                {
                    gone_reads += 1;
                    w.read = Some(Pending { due: now, tries: 0, cancelled: false });
                }
                None => {}
            }
        }
        out
    }

    #[cfg(test)]
    pub fn is_watching(&self, venue_order_id: &str) -> bool {
        self.lock().contains_key(venue_order_id)
    }

    #[cfg(test)]
    fn watching(&self) -> usize {
        self.lock().len()
    }
}

fn fill_event(f: &Found) -> serde_json::Value {
    serde_json::json!({
        "kind": "fill",
        "venue": "polymarket_us",
        "market_id": f.market,
        "order_id": f.venue_order_id,
        "cum": f.cum,
        "source": "rest",
        "ts_local_ns": now_ns(),
    })
}

pub async fn report(acks: &Sender<FeedMsg>, f: Found) {
    REPORTED.fetch_add(1, Ordering::Relaxed);
    eprintln!(
        "[fills] settled: polymarket_us order {} on {} has filled {} in all",
        f.venue_order_id, f.market, f.cum
    );
    let _ = acks.send(FeedMsg { line: fill_event(&f).to_string(), t_read: Instant::now() }).await;
}

/// The read loop. Ends when the engine's channel closes.
pub async fn run(watch: Arc<MakerFills>, sink: Arc<dyn OrderSink>, acks: Sender<FeedMsg>) {
    let mut listed: Option<Instant> = None;
    let mut was_stale: Option<bool> = None;
    loop {
        if acks.is_closed() {
            return;
        }
        let stale = crate::fills::pmus_order_stream_stale();
        if was_stale != Some(stale) {
            eprintln!(
                "[fills] polymarket_us ORDER stream {} ({}) — resting PM-US makers are \
                 listed every {}s",
                if stale { "STALE" } else { "current" },
                crate::fills::pmus_order_stream_age_s().map_or("no execution delivered yet".into(), |a| {
                    format!("newest execution {a:.0}s old")
                }),
                if stale { STALE_POLL } else { BACKSTOP_POLL }.as_secs()
            );
        }
        was_stale = Some(stale);
        let every = if stale { STALE_POLL } else { BACKSTOP_POLL };
        if watch.take_relist() {
            listed = None;
        }

        // One read a pass, so a burst of cancels cannot hold up the listing.
        // It is what finds the fills on the orders still resting.
        if let Some(id) = watch.due(Instant::now()).into_iter().next() {
            let (s, vid) = (sink.clone(), id.clone());
            let answer = match tokio::task::spawn_blocking(move || s.terminal_filled_qty(&vid)).await {
                Ok(Ok(n)) => Ok(n),
                Ok(Err(e)) => Err(e.to_string()),
                Err(e) => Err(format!("read task panicked: {e}")),
            };
            if let Some(f) = watch.on_terminal(&id, answer, Instant::now()) {
                report(&acks, f).await;
            }
            tokio::time::sleep(READ_GAP).await;
        }

        if watch.needs_listing() && listed.is_none_or(|t| t.elapsed() >= every) {
            let s = sink.clone();
            match tokio::task::spawn_blocking(move || s.resting_filled_qtys()).await {
                Ok(Ok(rows)) => {
                    for f in watch.on_listing(&rows, Instant::now()) {
                        report(&acks, f).await;
                    }
                }
                Ok(Err(e)) => {
                    LIST_FAILURES.fetch_add(1, Ordering::Relaxed);
                    eprintln!("[fills] polymarket_us open-orders listing failed: {e}");
                }
                Err(e) => {
                    LIST_FAILURES.fetch_add(1, Ordering::Relaxed);
                    eprintln!("[fills] polymarket_us open-orders listing panicked: {e}");
                }
            }
            listed = Some(Instant::now());
        }

        // Wake for the next read, the next listing, or a cancel; and at least
        // every STALE_POLL, so a stream that goes stale tightens the listing.
        let now = Instant::now();
        let mut until = now + STALE_POLL;
        if let Some(t) = listed.filter(|_| watch.needs_listing()) {
            until = until.min(t + every);
        }
        if let Some(d) = watch.next_due() {
            until = until.min(d);
        }
        tokio::select! {
            _ = watch.wake.notified() => {}
            _ = tokio::time::sleep_until(until.into()) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t0() -> Instant {
        Instant::now()
    }

    /// A venue that says every cancelled order filled nothing.
    #[derive(Default)]
    struct Book {
        rows: Mutex<BTreeMap<String, Option<i64>>>,
        listings: AtomicU64,
    }

    impl OrderSink for Book {
        fn place(&self, _: &arb_venue::PlaceRequest) -> Result<String, arb_venue::VenueError> {
            unreachable!()
        }
        fn cancel(&self, _: &arb_venue::CancelRequest) -> Result<(), arb_venue::VenueError> {
            unreachable!()
        }
        fn cancel_all_open(&self) -> Result<(), arb_venue::VenueError> {
            unreachable!()
        }
        fn resting_order_ids(&self) -> Result<Vec<String>, arb_venue::VenueError> {
            unreachable!()
        }
        fn terminal_filled_qty(&self, _: &str) -> Result<Option<i64>, arb_venue::VenueError> {
            Ok(Some(0))
        }
        fn resting_filled_qtys(&self) -> Result<BTreeMap<String, Option<i64>>, arb_venue::VenueError> {
            self.listings.fetch_add(1, Ordering::Relaxed);
            Ok(self.rows.lock().unwrap().clone())
        }
    }

    /// The fills on resting orders come from the listing, so it may not wait
    /// for the paced reads behind a burst of cancels.
    #[tokio::test]
    async fn a_burst_of_cancels_does_not_hold_up_the_listing() {
        let watch = Arc::new(MakerFills::default());
        for id in ["a1", "a2", "a3", "a4", "a5", "a6"] {
            watch.on_ack(id, "will-x", t0());
            watch.read_at(id, t0());
        }
        watch.on_ack("resting", "will-x", t0());
        let book = Arc::new(Book { rows: Mutex::new(rows(&[("resting", Some(2))])), ..Default::default() });
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let reader = tokio::spawn(run(watch, book, tx));
        let fill = tokio::time::timeout(Duration::from_millis(1500), rx.recv()).await;
        reader.abort();
        assert!(fill.expect("the listing waited").unwrap().line.contains(r#""order_id":"resting""#));
    }

    /// The stream does not replay what it missed while it was away.
    #[tokio::test]
    async fn a_new_stream_session_lists_the_open_orders_at_once() {
        let watch = Arc::new(MakerFills::default());
        watch.on_ack("resting", "will-x", t0());
        let book = Arc::new(Book { rows: Mutex::new(rows(&[("resting", Some(0))])), ..Default::default() });
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let reader = tokio::spawn(run(watch.clone(), book.clone(), tx));
        while book.listings.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        *book.rows.lock().unwrap() = rows(&[("resting", Some(2))]);
        watch.relist();
        let fill = tokio::time::timeout(Duration::from_millis(1500), rx.recv()).await;
        reader.abort();
        assert!(fill.expect("it waited for the interval").unwrap().line.contains(r#""cum":2"#));
    }

    /// A count that went down is not a final count.
    #[test]
    fn a_cancel_frame_below_an_earlier_fill_leaves_the_order_to_a_read() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        w.on_fill_frame("V1", 5);
        w.on_fill_frame("V1", 3);
        w.read_at("V1", t);
        assert_eq!(w.on_cancel_frame("V1", 4), None);
        assert_eq!(w.due(t), ["V1"]);
        assert_eq!(w.on_cancel_frame("V1", 5), Some(found("V1", 5)));
    }

    fn rows(r: &[(&str, Option<i64>)]) -> BTreeMap<String, Option<i64>> {
        r.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    fn found(id: &str, cum: i64) -> Found {
        Found { venue_order_id: id.into(), market: "will-x".into(), cum }
    }

    /// The 2026-11-29 shape: a bid filled, its cancel was acked 1.6 s later,
    /// and the stream never said so.
    #[test]
    fn a_cancelled_order_that_had_filled_is_reported() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        w.on_cancelled("V1", t);
        assert_eq!(w.due(t), ["V1"]);
        assert_eq!(w.on_terminal("V1", Ok(Some(20)), t), Some(found("V1", 20)));
        assert_eq!(w.watching(), 0, "settled, so no longer watched");
    }

    /// A cancel frame and a read can both answer for one order; whichever comes
    /// second finds nothing to say.
    #[test]
    fn a_cancel_settled_by_the_stream_is_not_read() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        w.read_at("V1", t + STREAM_WAIT);
        assert!(w.due(t).is_empty(), "the stream goes first");
        assert_eq!(w.on_cancel_frame("V1", 7), Some(found("V1", 7)));
        w.on_cancelled("V1", t);
        assert!(w.due(t + STREAM_WAIT).is_empty() && w.watching() == 0);
        assert_eq!(w.on_cancel_frame("V1", 7), None);
    }

    #[test]
    fn a_cancelled_order_that_filled_nothing_reports_nothing() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        w.on_cancelled("V1", t);
        assert_eq!(w.on_terminal("V1", Ok(Some(0)), t), None);
        assert_eq!(w.watching(), 0);
    }

    /// One round of reads, all answered `answer`, from `at`. Returns when the
    /// round ends.
    fn read_round(w: &MakerFills, id: &str, answer: Result<Option<i64>, String>, mut at: Instant) -> Instant {
        for i in 0..=READ_WAITS_S.len() {
            assert_eq!(w.due(at), [id], "read {i}");
            assert_eq!(w.on_terminal(id, answer.clone(), at), None);
            if let Some(s) = READ_WAITS_S.get(i) {
                assert!(w.due(at).is_empty(), "not again at once");
                at += Duration::from_secs(*s);
            }
        }
        at
    }

    /// A read that cannot be had is never a zero. It is read again, round
    /// after round, and given up on only after every round, on a gauge.
    #[test]
    fn an_unreadable_order_is_retried_then_given_up_on_loudly() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        w.on_cancelled("V1", t);
        let before = unverified();
        let mut at = t;
        for round in 1..=UNREAD_ROUNDS {
            at = read_round(&w, "V1", Err("503".into()), at);
            if round < UNREAD_ROUNDS {
                assert_eq!(w.watching(), 1, "round {round} is not the last");
                assert!(w.due(at + Duration::from_secs(60)).is_empty(), "it pauses");
                at += ROUND_PAUSE;
            }
        }
        assert_eq!(w.watching(), 0);
        assert!(unverified() > before);
    }

    /// The venue accepted the cancel and keeps saying the order is working.
    /// That is an answer, so the order is watched as resting again, not lost.
    #[test]
    fn a_cancelled_order_the_venue_still_reports_working_is_watched_again() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        w.on_cancelled("V1", t);
        let at = read_round(&w, "V1", Ok(None), t);
        assert_eq!(w.watching(), 1);
        assert!(w.needs_listing(), "back on the listing");
        assert_eq!(w.on_listing(&rows(&[("V1", Some(3))]), at), [found("V1", 3)]);
    }

    /// A listing that keeps leaving out a working order (one page of many)
    /// costs two reads for it, then none.
    #[test]
    fn an_order_listings_keep_missing_stops_being_read_on_absence() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        let mut at = t + LIST_GRACE;
        for _ in 0..LISTING_MISSES {
            let _ = w.on_listing(&rows(&[]), at);
            assert_eq!(w.due(at), ["V1"]);
            assert_eq!(w.on_terminal("V1", Ok(None), at), None);
            at += STALE_POLL;
        }
        let _ = w.on_listing(&rows(&[]), at);
        assert!(w.due(at).is_empty(), "its absence is no longer news");
        w.on_cancelled("V1", at);
        assert_eq!(w.due(at), ["V1"], "its cancel still is");
    }

    #[test]
    fn one_listing_starts_only_a_few_reads() {
        let (w, t) = (MakerFills::default(), t0());
        for i in 0..20 {
            w.on_ack(&format!("V{i:02}"), "will-x", t);
        }
        let at = t + LIST_GRACE;
        let _ = w.on_listing(&rows(&[]), at);
        assert_eq!(w.due(at).len(), GONE_READS_PER_LISTING);
        let _ = w.on_listing(&rows(&[]), at + STALE_POLL);
        assert_eq!(w.due(at + STALE_POLL).len(), 2 * GONE_READS_PER_LISTING, "the rest wait their turn");
    }

    #[test]
    fn a_cancel_the_venue_has_not_finished_is_read_again() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        w.on_cancelled("V1", t);
        assert_eq!(w.on_terminal("V1", Ok(None), t), None);
        assert_eq!(w.watching(), 1);
        assert_eq!(w.due(t + Duration::from_secs(1)), ["V1"]);
        assert_eq!(w.on_terminal("V1", Ok(Some(3)), t), Some(found("V1", 3)));
    }

    #[test]
    fn a_listing_reports_fills_on_resting_orders_once_each() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        w.on_ack("V2", "will-x", t);
        let l = rows(&[("V1", Some(4)), ("V2", Some(0)), ("NOT-OURS", Some(9))]);
        assert_eq!(w.on_listing(&l, t), [found("V1", 4)], "the shared account's orders are not ours");
        assert!(w.on_listing(&l, t).is_empty(), "already said");
        assert_eq!(w.on_listing(&rows(&[("V1", Some(6)), ("V2", None)]), t), [found("V1", 6)]);
    }

    /// Filled in full while the engine was not cancelling it: it drops off the
    /// book, so it is read.
    #[test]
    fn an_order_gone_from_the_book_is_read_after_the_grace() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        assert!(w.on_listing(&rows(&[]), t + Duration::from_secs(1)).is_empty());
        assert!(w.due(t + Duration::from_secs(1)).is_empty(), "too new to be on the list");
        let later = t + LIST_GRACE;
        assert!(w.on_listing(&rows(&[]), later).is_empty());
        assert_eq!(w.due(later), ["V1"]);
        assert_eq!(w.on_terminal("V1", Ok(Some(20)), later), Some(found("V1", 20)));
    }

    /// Missing from one listing but still working: back to being watched, not
    /// read over and over.
    #[test]
    fn an_order_a_listing_missed_goes_back_to_resting() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        let later = t + LIST_GRACE;
        let _ = w.on_listing(&rows(&[]), later);
        assert_eq!(w.on_terminal("V1", Ok(None), later), None);
        assert!(w.due(later + Duration::from_secs(600)).is_empty());
        assert!(w.needs_listing());
    }

    /// The listing saw a partial; the terminal read restates only a higher count.
    #[test]
    fn a_terminal_read_does_not_repeat_what_a_listing_reported() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        let _ = w.on_listing(&rows(&[("V1", Some(4))]), t);
        w.on_cancelled("V1", t);
        assert_eq!(w.on_terminal("V1", Ok(Some(4)), t), None);
    }

    #[test]
    fn a_cancel_for_an_order_not_watched_is_ignored() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_cancelled("V9", t);
        assert_eq!(w.watching(), 0);
        assert!(w.due(t).is_empty());
    }

    /// The event the engine reads: the venue's id, cumulative, and marked so a
    /// recovered fill can be counted.
    #[test]
    fn the_event_is_the_streams_fill_shape() {
        let v = fill_event(&found("V1", 20));
        assert_eq!(v["kind"], "fill");
        assert_eq!(v["venue"], "polymarket_us");
        assert_eq!(v["order_id"], "V1");
        assert_eq!(v["market_id"], "will-x");
        assert_eq!(v["cum"], 20);
        assert_eq!(v["source"], "rest");
    }
}
