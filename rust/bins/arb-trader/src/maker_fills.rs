//! Venue truth for fills on the PM-US maker orders this process rests.
//!
//! The private ORDER stream (`fills::pmus_fill_feed`) is the fast path, and it
//! can fall behind without dropping. On 2026-11-29 it served a backlog 35 min
//! to 1 h 45 min old, and each reconnect began far behind again. A maker that
//! filled in the gap was cancelled on its next reprice (PM-US acks a cancel of
//! a filled order as a success), so nothing restated the fill before a restart
//! discarded the id that would have attributed it. The leg went naked.
//!
//! This task reads the venue for every PM-US maker the executor placed:
//!   * once the venue accepts its cancel, the order's terminal cumulative fill;
//!   * on a listing of open orders, the fills on those still resting, plus a
//!     terminal read for any that left the book without a cancel of ours.
//!
//! The listing runs every [`STALE_POLL`] while
//! `fills::pmus_order_stream_stale()` and every [`BACKSTOP_POLL`] otherwise.
//!
//! What it finds goes to the engine as an ordinary `fill` event on the venue's
//! id, the shape the stream emits. The fill ledger takes cumulative counts, so
//! whichever report comes first mints the hedge and the other is a no-op.

use crate::feed::FeedMsg;
use crate::sink::OrderSink;
use arb_core::clock::now_ns;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::Sender;

/// Listing interval while the stream cannot be trusted.
const STALE_POLL: Duration = Duration::from_secs(5);
/// Listing interval while it can. It catches a fill whose frame was lost
/// outright, and retires orders that filled without being cancelled.
const BACKSTOP_POLL: Duration = Duration::from_secs(60);
/// An order acked this recently may not be on the open-orders list yet.
const LIST_GRACE: Duration = Duration::from_secs(10);
/// Seconds to wait after each read that did not settle the order: about four
/// minutes over eight reads, then it is given up on, loudly.
const READ_BACKOFF_S: [u64; 8] = [1, 2, 5, 10, 30, 60, 60, 60];

static REPORTED: AtomicU64 = AtomicU64::new(0);
static UNVERIFIED: AtomicU64 = AtomicU64::new(0);
static LIST_FAILURES: AtomicU64 = AtomicU64::new(0);

/// Fill events this task sent the engine. Most restate what the stream already
/// said; the engine's `pmus_fills_recovered` counts the ones it had not.
pub fn reported() -> u64 {
    REPORTED.load(Ordering::Relaxed)
}

/// Orders whose fill state could not be settled after every read. Must stay 0:
/// each is a maker whose fills, if any, nothing will ever report.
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
    read: Option<Pending>,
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

#[derive(Default)]
pub struct MakerFills {
    orders: Mutex<BTreeMap<String, Watched>>,
    wake: tokio::sync::Notify,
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
            read: None,
        });
    }

    /// The venue accepted our cancel of it. That says nothing about whether
    /// it filled first, so read it now.
    pub fn on_cancelled(&self, venue_order_id: &str, now: Instant) {
        if let Some(w) = self.lock().get_mut(venue_order_id) {
            w.read = Some(Pending { due: now, tries: 0, cancelled: true });
            self.wake.notify_one();
        }
    }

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
        let why = match answer {
            Ok(Some(cum)) => {
                let w = g.remove(venue_order_id)?;
                return (cum > w.reported).then(|| Found {
                    venue_order_id: venue_order_id.to_string(),
                    market: w.market,
                    cum,
                });
            }
            // It never left the book: the listing that missed it lagged.
            Ok(None) if !p.cancelled => {
                w.read = None;
                return None;
            }
            Ok(None) => "the venue still reports it working".to_string(),
            Err(e) => e,
        };
        p.tries += 1;
        match READ_BACKOFF_S.get(p.tries - 1) {
            Some(&s) if p.tries < READ_BACKOFF_S.len() => {
                p.due = now + Duration::from_secs(s);
            }
            _ => {
                let w = g.remove(venue_order_id)?;
                UNVERIFIED.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "[fills] ### polymarket_us order {venue_order_id} on {}: {} reads could \
                     not settle what it filled ({why}). If it filled, NOTHING will report \
                     it now. CHECK THE VENUE. pmus_maker_fills_unverified={}",
                    w.market,
                    READ_BACKOFF_S.len(),
                    unverified()
                );
            }
        }
        None
    }

    /// What one open-orders listing said, keyed by venue id.
    fn on_listing(&self, rows: &BTreeMap<String, Option<i64>>, now: Instant) -> Vec<Found> {
        let mut out = Vec::new();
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
                None if now.saturating_duration_since(w.acked) >= LIST_GRACE => {
                    w.read = Some(Pending { due: now, tries: 0, cancelled: false });
                }
                None => {}
            }
        }
        out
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

async fn report(acks: &Sender<FeedMsg>, f: Found) {
    REPORTED.fetch_add(1, Ordering::Relaxed);
    eprintln!(
        "[fills] REST: polymarket_us order {} on {} has filled {} in all",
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
                "[fills] polymarket_us ORDER stream {} (newest execution {}s old) — resting \
                 PM-US makers are listed every {}s",
                if stale { "STALE" } else { "current" },
                crate::fills::pmus_order_stream_age_s().map_or("unknown".into(), |a| format!("{a:.0}")),
                if stale { STALE_POLL } else { BACKSTOP_POLL }.as_secs()
            );
        }
        was_stale = Some(stale);
        let every = if stale { STALE_POLL } else { BACKSTOP_POLL };

        for id in watch.due(Instant::now()) {
            let (s, vid) = (sink.clone(), id.clone());
            let answer = match tokio::task::spawn_blocking(move || s.terminal_filled_qty(&vid)).await {
                Ok(Ok(n)) => Ok(n),
                Ok(Err(e)) => Err(e.to_string()),
                Err(e) => Err(format!("read task panicked: {e}")),
            };
            if let Some(f) = watch.on_terminal(&id, answer, Instant::now()) {
                report(&acks, f).await;
            }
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

    #[test]
    fn a_cancelled_order_that_filled_nothing_reports_nothing() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        w.on_cancelled("V1", t);
        assert_eq!(w.on_terminal("V1", Ok(Some(0)), t), None);
        assert_eq!(w.watching(), 0);
    }

    /// A read that cannot be had is never a zero. It is read again, and given
    /// up on only after every retry, on a gauge.
    #[test]
    fn an_unreadable_order_is_retried_then_given_up_on_loudly() {
        let (w, t) = (MakerFills::default(), t0());
        w.on_ack("V1", "will-x", t);
        w.on_cancelled("V1", t);
        let before = unverified();
        let mut at = t;
        for (i, wait) in READ_BACKOFF_S.iter().enumerate() {
            assert_eq!(w.due(at), ["V1"], "read {i}");
            assert_eq!(w.on_terminal("V1", Err("503".into()), at), None);
            if i + 1 < READ_BACKOFF_S.len() {
                assert!(w.due(at).is_empty(), "not again at once");
                at += Duration::from_secs(*wait);
            }
        }
        assert_eq!(w.watching(), 0);
        assert!(unverified() > before);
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
