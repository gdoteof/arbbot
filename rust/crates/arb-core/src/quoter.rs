//! Maker-quoter policy — port of src/arbbot/exec/quoter.py under the
//! intent-parity gate (scripts/intent_replay.py is the Python reference).
//!
//! Harness conventions (both sides identical): jitter knobs 0 (exact-match
//! deadband, no random), clip 5, min_requote_s 15.0 of TAPE time, default
//! Market metadata (tick 0.01), risk always allows, kill switch off, mock
//! gateway with globally sequential ids "m1","m2",... Canonical intent lines
//! are `crate::intent::Intent` values (sorted keys, compact separators,
//! integral floats printed with ".0" — matching Python json.dumps). This
//! emits the DECISION; `Intent::to_line` is the only thing that emits bytes.

use crate::book::BookBuilder;
use crate::fees::FeeSchedule;
use crate::intent::{self, Intent};
use crate::model::{BookSide, Venue};
use crate::price_grid::PriceGrid;
use crate::scan::{maker_ask_quote, maker_quote, maker_ask_quote_limit, maker_quote_limit, Cx, MarketMeta, Rel, RelType, D};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Mirror of quoter.py TOXGATE_MAX / TOXGATE_MAX_AGE. Public because the
/// binary that loads the feed decides whether it is usable BEFORE installing
/// it, and both halves must answer to the same numbers.
pub const TOXGATE_MAX: f64 = 0.03;
pub const TOXGATE_MAX_AGE: f64 = 120.0;

/// How far AHEAD of the reader's clock a feed's `ts` may sit before it stops
/// being clock jitter and starts being a corrupt timestamp. Both processes
/// share a machine, so a real skew here is seconds at most; the bound exists
/// because the failure it catches is unbounded in the permissive direction.
pub const TOXGATE_MAX_SKEW: f64 = 5.0;

/// How long a resting quote may want a DIFFERENT price, continuously, while the
/// risk gate refuses the replacement, before the quote is pulled instead of
/// frozen. Same clock as `min_requote_s` (the book event's `ts_local_ns` live,
/// tape time in replay).
///
/// 2x `min_requote_s`. The quoter's own unit of "a price that has settled" is
/// one requote window, so a refusal that outlives TWO of them is not a blip
/// between a fill and its offset — it is the state of the account. Below that
/// the old rule holds and the quote stays: a cap refusal is not, on its own,
/// evidence that the resting price is wrong.
///
/// BE CLEAR ABOUT WHAT THIS BUYS. It is NOT the anti-churn bound — that comes
/// from `resting.remove` at the pull and the single site that refills
/// `resting`, and holds identically at 0s. What the delay buys is not going
/// flat on a cap breach that lasts one event, and what it COSTS is up to 30s of
/// a live quote at a price this quoter has already rejected. That is the whole
/// trade; 30s is a judgement about which side of it hurts more, not a
/// measurement.
const CAP_REFUSAL_PULL_S: f64 = 30.0;

/// The research toxicity shadow feed (data/exec/toxgate.json), loaded by the
/// caller (file I/O stays outside arb-core). Mirrors quoter.py `_toxgate`
/// EXCEPT that a stale feed (doc ts older than TOXGATE_MAX_AGE vs `now`) no
/// longer fails open — see [`ToxVerdict::Untrusted`].
/// One risk consultation per would-be place.
///
/// The engine implements this: it owns the exposure fold, the balances and the
/// caps, none of which belong in a pure quoter. `None` on a Quoter means ALWAYS
/// ALLOW, which is what the golden/intent replays want — risk is not part of
/// the decision contract they pin.
pub trait RiskGate: Send + Sync {
    /// `notional` is the clip in USD (a prediction-market contract is ~$1, so
    /// contracts and dollars are the same number — Python passes
    /// `Decimal(q)`). `venue` is the leg being quoted, which is the venue whose
    /// cash the order would spend.
    ///
    /// `rests_on` is the (market, side) the order would REST on, and an ALLOWED
    /// check RESERVES `notional` against it. Without that this call is a pure
    /// read: the quoter consults the gate once per (leg, side) and then rests
    /// the order, and every other resting quote in the process consults the
    /// same unchanged number — so a capital cap with headroom for one clip
    /// authorises one clip per quoting side, all live at the venue at once.
    /// `None` is an order that does NOT rest (a marketable IOC), which reserves
    /// nothing.
    ///
    /// A slot that already holds a reservation does not count against itself:
    /// an amend replaces the quote on its own slot rather than adding to it.
    fn check(
        &self,
        rel: &Rel,
        venue: Venue,
        notional: i64,
        rests_on: Option<(&str, BookSide)>,
    ) -> RiskVerdict;

    /// Would [`RiskGate::check`] still allow this quote resting on this (market,
    /// side)? A pure read: it reserves nothing, and it is how a quote that is
    /// not repricing gets re-asked after a fill moves the exposure it was
    /// admitted against.
    fn admits(
        &self,
        rel: &Rel,
        venue: Venue,
        notional: i64,
        rests_on: (&str, BookSide),
    ) -> bool;

    /// The quote reserved on this (market, side) is no longer resting, so give
    /// its capital back. A slot holding no reservation is a no-op, which is
    /// what makes this safe to call from every path a quote can leave by — a
    /// reservation that leaks is a cap that ratchets shut and silently stops
    /// all trading, which is worse than the bug it fixes.
    fn release(&self, rel_id: &str, market_id: &str, side: BookSide);
}

pub struct RiskVerdict {
    pub allowed: bool,
    /// Human-readable cap breaches, surfaced verbatim in the `skip` intent.
    pub reasons: Vec<String>,
    /// Contracts still under this relationship's TOPIC budget, or `None` when
    /// no topic budget applies. Carried through from `arb_core::risk::Decision`
    /// so a refused quote can be re-priced at what the topic WILL take instead
    /// of being dropped. See the resize in [`Quoter::on_book`]. The trader's
    /// gate tightens it to the room under its per-event loss cap or the
    /// relationship's own tail cap when either is smaller.
    pub topic_headroom: Option<i64>,
}

pub struct Toxgate {
    pub ts: f64,
    /// market_id -> side ("bid"/"ask") -> expected adverse cost per contract
    ///
    /// Keyed by the WIRE spelling because that is what the research file on
    /// disk contains; the lookup below is the only reader, and it asks with
    /// `BookSide::as_str`. A key that is neither is simply never asked for,
    /// which is the same fail-open a missing entry gets.
    pub markets: HashMap<String, HashMap<String, f64>>,
}

/// What the toxicity feed says about one (market, side) — including the case
/// where it can say nothing at all.
#[derive(Debug, PartialEq)]
pub enum ToxVerdict {
    /// Scored at or under `TOXGATE_MAX`, or carried by a current feed that
    /// simply does not list this market. Absence from a CURRENT feed is not
    /// evidence of toxicity; absence of the feed is a different answer.
    Clear,
    /// Expected adverse cost per contract, above `TOXGATE_MAX`.
    Toxic(f64),
    /// This side IS scored by the model, and the score in hand is `age_s`
    /// behind the caller's clock.
    ///
    /// Stale used to be `None` — indistinguishable from "not listed", i.e. a
    /// free pass. `Toxgate` carries ONE `ts`, captured when the file was read,
    /// so a gate nothing reloads goes permanently open TOXGATE_MAX_AGE after
    /// startup: two minutes of gating and then silence. The caller that owns
    /// the file owns reloading it; what this type owes is refusing to pretend
    /// a stale opinion is a current one.
    ///
    /// Reversing Python's fail-open (`quoter.py:61`, deliberate and
    /// documented) is a POLICY change and is meant as one. What is not a
    /// policy change is the scope: only a side the model actually covers is
    /// withheld. See `verdict` for why that distinction carries the whole
    /// weight here.
    Untrusted { age_s: f64 },
}

impl Toxgate {
    /// Parse `data/exec/toxgate.json`. `None` is a document this gate cannot
    /// read at all — including one with no numeric `ts`, because a feed that
    /// cannot say how old it is cannot be trusted to be current.
    pub fn from_json(doc: &str) -> Option<Toxgate> {
        let v: serde_json::Value = serde_json::from_str(doc).ok()?;
        let ts = v.get("ts")?.as_f64()?;
        let mut markets: HashMap<String, HashMap<String, f64>> = HashMap::new();
        if let Some(ms) = v.get("markets").and_then(|x| x.as_object()) {
            for (mid, sides) in ms {
                let mut by_side = HashMap::new();
                if let Some(so) = sides.as_object() {
                    for (side, score) in so {
                        if let Some(f) = score.as_f64() {
                            by_side.insert(side.clone(), f);
                        }
                    }
                }
                markets.insert(mid.clone(), by_side);
            }
        }
        Some(Toxgate { ts, markets })
    }

    /// One consultation. `now` is the caller's clock in the feed's own units
    /// (epoch seconds).
    ///
    /// THE LOOKUP COMES FIRST, and that ordering is the whole proportionality
    /// of this gate. Checking the age first makes a stale feed refuse every
    /// side in the book, including every side the model has never had an
    /// opinion about — and it never will have one about most of them, because
    /// this feed is Kalshi-only by construction. Measured on the live registry:
    /// of the 80 legs across the 40 quoting relationships, 42 are Kalshi (35
    /// scored) and 38 are Polymarket / PM-US (0 scored, ever). Age-first
    /// withholds those 38 for no safety gain at all.
    ///
    /// So: a (market, side) the document does not carry is `Clear` whatever
    /// the age — silence from a model is not a refusal by it. A side the model
    /// DOES cover is only ever quoted on a CURRENT opinion.
    ///
    /// A feed stamped SLIGHTLY in the future stays usable — the research
    /// writer and this engine share a machine, so a fractionally-ahead `ts` is
    /// float rounding, and withholding scored sides over it is the wrong
    /// failure. Past `TOXGATE_MAX_SKEW` it is not rounding, and the direction
    /// matters: an unbounded future `ts` is PERMANENTLY current, which
    /// silently disables `tox_tick`, the staleness gauge and every `Untrusted`
    /// verdict at once. That is a gate frozen open — the exact defect this
    /// type exists to prevent, arrived at from the other side. A writer that
    /// starts emitting milliseconds is all it takes.
    pub fn verdict(&self, market_id: &str, side: BookSide, now: f64) -> ToxVerdict {
        let Some(score) = self.markets.get(market_id).and_then(|m| m.get(side.as_str())).copied()
        else {
            return ToxVerdict::Clear; // not covered by the model
        };
        let age_s = now - self.ts;
        if !(-TOXGATE_MAX_SKEW..=TOXGATE_MAX_AGE).contains(&age_s) {
            return ToxVerdict::Untrusted { age_s };
        }
        if score > TOXGATE_MAX {
            return ToxVerdict::Toxic(score);
        }
        ToxVerdict::Clear
    }
}

pub fn maker_leg_indices(rtype: RelType) -> Vec<usize> {
    match rtype {
        RelType::CrossVenueEquivalent | RelType::EquivalentPair => vec![0, 1],
        RelType::Implies => vec![1], // consequent only
        _ => vec![],
    }
}

struct RestingQuote {
    order_id: String,
    price: D,
    count: i64,
    /// Whether NOTHING was resting at `price` in the book this quote was priced
    /// off — i.e. whether we opened the level or joined one. It is the only
    /// record of our queue position, and it has to be taken at placement:
    /// afterwards the book aggregates us with everyone else at that price and
    /// no update distinguishes an order ahead of ours from one behind it.
    ///
    /// Read by `touch_excl_self`, which is where what it costs to get this
    /// wrong in either direction is written down.
    first_at_price: bool,
}

/// The clip a quote rests is SIZED TO THE HEDGE, between these bounds.
///
/// It used to be a flat 5 with a binary gate: `hedge_has_depth` refused the
/// side unless the hedge leg's touch held at least 5, and every quote that
/// passed rested exactly 5 however deep that touch was. Both halves cost us.
/// Measured over the 101 markets of the tradable universe on 2026-08-20, the
/// Kalshi touch — the thin side, and the one that gates most hedges — has a
/// MEDIAN of 21 contracts:
///
/// ```text
///   flat 5     quote 84.8% of the time x  5 =  4.2 contracts/opportunity
///   flat 25    quote 49.2% of the time x 25 = 12.3   (loses half the books)
///   adaptive   quote 84.8% of the time, sized  = 16.5
/// ```
///
/// So a flat raise buys size by dropping the thin books out of quoting
/// altogether, and sizing to the hedge beats it on BOTH counts. `MIN_CLIP` is
/// what replaces the old gate: below it the hedge cannot cover a fill and the
/// side is not quoted at all.
///
/// The ceiling is a LEGGING bound, not a capital one, and it is in DOLLARS.
/// A clip can be left one-legged on either leg: on the quoted one between a
/// maker fill and the hedge IOC landing (~40-70ms observed), and on the hedge
/// one if a hedge lands twice. A leg left alone can lose everything it cost.
/// The two legs of a locked basket cost about $1 a contract between them, so
/// a clip may hold `CLIP_RISK_USD` of the DEARER leg and no more: 100
/// contracts of an even-money pair, 50 of a longshot. Dollars at risk on one
/// leg are the unit the naked limit is already measured in.
///
/// $50 is what the 50-contract ceiling this replaced could lose on one leg at
/// a price of 1.00, so no clip risks more than the largest one did under it,
/// and it buys at least 50 contracts of any leg. Under that ceiling every
/// fill that took a whole clip took it in a single fill, with the hedge touch
/// deeper than the clip at that moment.
///
/// `MAX_CLIP` is what the dollars come to at a price of 0.50, where the
/// dearer leg is cheapest. Raising them wants `hedges_naked` watched, not
/// just headroom.
pub const MIN_CLIP: i64 = 3;
pub const CLIP_RISK_USD: i64 = 50;
pub const MAX_CLIP: i64 = 2 * CLIP_RISK_USD;

pub struct Quoter {
    price_grids: HashMap<String, Option<PriceGrid>>,
    pub rel: Rel,
    /// The FALLBACK clip, and the reservation a side takes before its hedge
    /// depth is known. Live sizing is [`Quoter::hedge_clip`].
    clip: i64,
    min_requote_s: f64,
    /// Pre-computed `_apr_margin()` (min_apr/resolve_years are static per
    /// harness run; quoter.py recomputes the same value per call). None when
    /// the APR hurdle is disabled — exact original behavior (subtracting the
    /// Python Decimal(0) is a numeric no-op through quantize_cent).
    apr_margin: Option<D>,
    /// The hold `set_apr` was last given, so the gap override prices the same
    /// one.
    resolve_years: Option<f64>,
    /// The gap override (`set_gap`): the lock a quote may carry where it
    /// falls short of `apr_margin`, and the most contracts this pair's quotes
    /// may rest between them while one of them is such a quote.
    gap: Option<(D, i64)>,
    /// (market_id, side) pairs another subsystem owns (maker-unwind exit
    /// asks) — `target` returns None so any entry quote cancels, none rests.
    suppress: HashSet<(String, BookSide)>,
    /// Toxicity gate feed; None => gate off (exact original behavior).
    toxgate: Option<Arc<Toxgate>>,
    risk: Option<Arc<dyn RiskGate>>,
    resting: HashMap<(usize, BookSide), RestingQuote>,
    last_quote_ts: HashMap<(usize, BookSide), f64>,
    /// When this (leg, side) FIRST wanted a price the risk gate would not let it
    /// post. Set on the refusal, cleared the moment either half stops being
    /// true — the gate allows again, or the book comes back to the resting
    /// price — so it measures one continuous run of "mispriced AND refused";
    /// see [`CAP_REFUSAL_PULL_S`].
    ///
    /// Also cleared wherever the QUOTE is destroyed (this pull, the unviable
    /// cancel, `cancel_all`), because it times a quote and an entry outliving
    /// its quote is a lie about how long the next one has been wrong. Nothing
    /// today could act on such an entry — only a place refills `resting`, and a
    /// place clears this — but a reconciliation path that adopted a live venue
    /// order into `resting` would pull it on its first refusal, having never
    /// been mispriced for a second.
    refused_since: HashMap<(usize, BookSide), f64>,
    /// (market_id, side) -> the tape time before which nothing new is placed
    /// there ([`Quoter::hold_after_sweep`]).
    swept: HashMap<(String, BookSide), f64>,
}

fn default_meta(cx: &mut Cx) -> MarketMeta {
    MarketMeta::default_for_golden(cx)
}

impl Quoter {
    pub fn new(rel: Rel) -> Self {
        Quoter {
            price_grids: HashMap::new(),
            rel,
            clip: 5,
            min_requote_s: 15.0,
            apr_margin: None, // hurdle off
            resolve_years: None,
            gap: None,
            suppress: HashSet::new(),
            toxgate: None,
            risk: None,
            resting: HashMap::new(),
            last_quote_ts: HashMap::new(),
            refused_since: HashMap::new(),
            swept: HashMap::new(),
        }
    }

    /// quoter.py `_apr_margin`: lock/(1-lock)/yrs >= apr => lock >= a/(1+a),
    /// a = Decimal(str(min_apr))/100 * Decimal(str(resolve_years)), quantized
    /// to 0.0001 HALF_EVEN. `str(float)` == serde_json f64 formatting (both
    /// shortest-repr with ".0" on integral values), so parse THAT string.
    pub fn set_apr(&mut self, cx: &mut Cx, min_apr: f64, resolve_years: Option<f64>) {
        self.apr_margin = None;
        // The override is sized against one hurdle on one day, so a new
        // hurdle clears it and whoever installed it sizes it again.
        self.gap = None;
        self.resolve_years = resolve_years;
        if min_apr <= 0.0 {
            return;
        }
        let Some(yrs) = resolve_years else { return };
        if yrs == 0.0 {
            return; // Python: `not self.resolve_years`
        }
        self.apr_margin = Some(Self::margin_for(cx, min_apr, yrs));
    }

    /// The lock per contract that annualizes to `apr` %/yr over `yrs`: the
    /// `a/(1+a)` of `set_apr`.
    fn margin_for(cx: &mut Cx, apr: f64, yrs: f64) -> D {
        let apr_s = serde_json::to_string(&apr).expect("f64 json");
        let yrs_s = serde_json::to_string(&yrs).expect("f64 json");
        let apr = cx.parse_exact(&apr_s);
        let yrs_d = cx.parse_exact(&yrs_s);
        let hundred = cx.from_i64(100);
        let a0 = cx.div(apr, hundred);
        let a = cx.mul(a0, yrs_d);
        let one = cx.one;
        let denom = cx.add(one, a);
        let m = cx.div(a, denom);
        cx.quantize_4dp(m)
    }

    /// The lock the gap override asks of this pair: `floor` dollars a
    /// contract, or what `stuck_apr` %/yr held to resolution needs when that
    /// is more. `None` when the override does not apply here: there is no
    /// hurdle or no resolve date, or the hurdle already asks no more.
    ///
    /// The hurdle prices a fill as held to resolution, which is the wrong
    /// hold for a wide gap: lots entered at 8c or more a contract on pairs
    /// more than a month out were mostly sold back within a day, whatever
    /// their resolve date. `stuck_apr` is what the lot still pays if it is
    /// never sold back.
    pub fn gap_margin(&self, cx: &mut Cx, floor: f64, stuck_apr: f64) -> Option<D> {
        let hurdle = self.apr_margin?;
        let yrs = self.resolve_years?;
        let floor = cx.parse_exact(&serde_json::to_string(&floor).expect("f64 json"));
        let stuck = Self::margin_for(cx, stuck_apr, yrs);
        let gap = if cx.cmp(stuck, floor) == Ordering::Greater { stuck } else { floor };
        (cx.cmp(gap, hurdle) == Ordering::Less).then_some(gap)
    }

    /// Install the gap override, or clear it with `None`. While it is
    /// installed a quote the APR hurdle refuses may still rest, if it locks
    /// `margin` and fits in what is left of `room` contracts once this
    /// pair's other quotes are counted (`gap_for`). A quote the hurdle admits
    /// is priced and sized as it is without the override. Room for less than
    /// [`MIN_CLIP`] installs nothing.
    pub fn set_gap(&mut self, gap: Option<(D, i64)>) {
        self.gap = gap.filter(|&(_, room)| room >= MIN_CLIP);
    }

    /// The installed gap override: its lock and the room it has left.
    pub fn gap(&self) -> Option<(D, i64)> {
        self.gap
    }

    /// Contracts this pair's quotes rest, every side together.
    pub fn resting_ct(&self) -> i64 {
        self.resting.values().map(|q| q.count).sum()
    }

    /// The gap override's lock, and how much of its room is left for the
    /// quote at `key`: the room less what this pair's other quotes rest,
    /// however they were priced. Two sides of one pair can price off the same
    /// gap, and between them they rest no more than the one room.
    fn gap_for(&self, key: (usize, BookSide)) -> Option<(D, i64)> {
        let (margin, room) = self.gap?;
        let others: i64 =
            self.resting.iter().filter(|(k, _)| **k != key).map(|(_, q)| q.count).sum();
        Some((margin, room - others))
    }

    /// Cancel each resting quote these books no longer admit
    /// (`rests_safely`). `on_book` gives the same answer on the pair's next
    /// event; this is for when the gap override's room has just shrunk, which
    /// is not a book event and on a quiet pair may be hours from one.
    pub fn pull_past_room(
        &mut self,
        cx: &mut Cx,
        fees: &FeeSchedule,
        books: &BookBuilder,
        now: f64,
        intents: &mut Vec<Intent>,
    ) {
        let mut keys: Vec<_> = self.resting.keys().copied().collect();
        keys.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.as_str().cmp(b.1.as_str())));
        // One at a time: a quote that goes leaves its room to the next.
        for key in keys {
            let safe = self.resting.get(&key).is_some_and(|q| self.rests_safely(cx, fees, books, key, q));
            if !safe {
                self.cancel_keys(vec![key], cx, now, intents);
            }
        }
    }

    /// The price for a side, with the clip and the lock it was priced at: the
    /// APR hurdle's at `clip`, or failing that the gap override's at no more
    /// than its room.
    fn priced(
        &self,
        cx: &mut Cx,
        fees: &FeeSchedule,
        books: &BookBuilder,
        i: usize,
        side: BookSide,
        clip: i64,
    ) -> Option<(D, i64, Option<D>)> {
        let hurdle = self.apr_margin;
        let Some((gap, room)) = self.gap_for((i, side)).filter(|&(_, room)| room >= MIN_CLIP) else {
            return self.target(cx, fees, books, i, side, clip, hurdle).map(|t| (t, clip, hurdle));
        };
        // The override's lock is the smaller of the two, so a side it refuses
        // at this clip the hurdle refuses as well. Asked first, a pair with no
        // gap to speak of is still priced once.
        let loose = self.target(cx, fees, books, i, side, clip, Some(gap))?;
        if let Some(t) = self.target(cx, fees, books, i, side, clip, hurdle) {
            return Some((t, clip, hurdle));
        }
        if clip <= room {
            return Some((loose, clip, Some(gap)));
        }
        self.target(cx, fees, books, i, side, room, Some(gap)).map(|t| (t, room, Some(gap)))
    }

    /// Whether the quote resting at `key` still locks what it must on these
    /// books: the hurdle's lock, or the gap override's for a quote that fits
    /// the room it has left.
    fn rests_safely(
        &self,
        cx: &mut Cx,
        fees: &FeeSchedule,
        books: &BookBuilder,
        key: (usize, BookSide),
        curq: &RestingQuote,
    ) -> bool {
        let (i, side) = key;
        let leg_market = &self.rel.legs[i].market_id;
        let metas = |_: &crate::scan::RelLeg| default_meta(&mut Cx::default());
        let size = cx.from_i64(curq.count);
        let bid_limit = if self.price_grids.contains_key(leg_market) { maker_quote_limit } else { maker_quote };
        let ask_limit = if self.price_grids.contains_key(leg_market) { maker_ask_quote_limit } else { maker_ask_quote };
        let limit = match side {
            BookSide::Bid => bid_limit(cx, fees, &self.rel, i, books, &metas, size),
            BookSide::Ask => ask_limit(cx, fees, &self.rel, i, books, &metas, size),
        };
        let gap = self.gap_for(key).filter(|&(_, room)| curq.count <= room);
        limit.is_some_and(|l| {
            Self::locks(cx, side, curq.price, l, self.apr_margin)
                || gap.is_some_and(|(m, _)| Self::locks(cx, side, curq.price, l, Some(m)))
        })
    }

    /// Whether `price` on `side` leaves `margin` of lock inside `limit`, the
    /// price at which the hedge only breaks even.
    fn locks(cx: &mut Cx, side: BookSide, price: D, limit: D, margin: Option<D>) -> bool {
        match side {
            BookSide::Bid => {
                let p = margin.map_or(limit, |m| cx.sub(limit, m));
                cx.cmp(price, p) != Ordering::Greater
            }
            BookSide::Ask => {
                let p = margin.map_or(limit, |m| cx.add(limit, m));
                cx.cmp(price, p) != Ordering::Less
            }
        }
    }

    pub fn set_suppress(&mut self, pairs: HashSet<(String, BookSide)>) {
        self.suppress = pairs;
    }

    /// None explicitly disables this market until usable metadata arrives.
    /// Absent entries retain the legacy penny grid for deterministic replay.
    pub fn set_price_grid(&mut self, market: &str, grid: Option<PriceGrid>) {
        self.price_grids.insert(market.to_string(), grid);
    }

    /// A taker has just swept `side` of `market`: open no quote there before
    /// tape time `until`. A quote opened behind a sweep is priced off the
    /// OTHER venue's book, which has not answered the sweep yet and is where
    /// the hedge would have to fill.
    ///
    /// Only an order for a side this quoter has nothing resting on is
    /// withheld. A quote it already has there (`resting`) is not cancelled,
    /// and is repriced or pulled exactly as it would be without a hold.
    pub fn hold_after_sweep(&mut self, market: &str, side: BookSide, until: f64) {
        self.swept.insert((market.to_string(), side), until);
    }

    pub fn set_risk(&mut self, risk: Option<Arc<dyn RiskGate>>) {
        self.risk = risk;
    }

    pub fn set_toxgate(&mut self, tox: Option<Arc<Toxgate>>) {
        self.toxgate = tox;
    }

    /// Best price on `side` from OTHER participants — the level `target` has to
    /// beat. Our own resting size is netted out of its level, and a level we
    /// were FIRST at is skipped whole.
    ///
    /// The netting alone reads an aggregated L2 book as if it carried queue
    /// position, and it does not: at one price the only thing separating two
    /// orders is time. Whether the residual at our price is competition depends
    /// entirely on whether it arrived before or after us, and no book update
    /// says so — which is why `RestingQuote::first_at_price` answers it from the
    /// book we placed off instead.
    ///
    /// JOIN-BEHIND, measured on the 2026-08-14 tape. On
    /// KXNOBELPEACE-26-SUD:bid the netting ran 2,836 places for 7 fills
    /// (405:1). The cycle is deterministic and it flipped 100% of the time: a
    /// counterparty adds size at our resting 0.25 (15-23s AFTER our place, so
    /// our priority there is real), the residual makes 0.25 look contested, we
    /// step to 0.26 and go to the back of a new queue — and when they pull, the
    /// residual goes with them and we step back to 0.25, behind whoever joined
    /// meanwhile. Each round trip pays a tick to forfeit the priority we
    /// already had. A 16-minute window with our order alone at the level
    /// produced zero requotes, so nothing but the joiner drives it, and the
    /// 47-112ms cancel-to-feed latency is not in it.
    ///
    /// WHY THE SKIP IS NOT UNCONDITIONAL. Because `target` posts AT the touch
    /// whenever the profitable limit lands exactly on it, resting at a price is
    /// NOT evidence of owning it. On the golden tape, `cpc-btc-*-140k:ask`
    /// rests at 0.07 against a level holding 1,500,238 lots — a wall we joined,
    /// every lot of it ahead of ours, with the next offer 83 ticks away at
    /// 0.90. Skipping that on price equality alone hands `target` a 0.90
    /// competitor, so the quote abandons the touch for 0.89, and once it leaves
    /// the wall it is foreign again and the quote comes straight back: 1 place
    /// became 218 on that market alone, four of the btc rungs did the same, and
    /// 182 became 1,212 across the tape. Trading a 1-tick oscillation for an
    /// 82-cent one is not a fix.
    ///
    /// So the skip asks who was here first, and only the case the tape actually
    /// shows — a level we opened, joined later by someone behind us — is exempt
    /// from the netting.
    ///
    /// The skip answers "whom must we beat to stay first", and nothing more. It
    /// makes the queue behind us invisible, so on its own it would let `target`
    /// RETREAT off that level as soon as the competition beyond it thinned — to
    /// a price behind everyone queued there. [`Quoter::leads_a_queue`] is what
    /// stops that.
    fn touch_excl_self(
        &self,
        cx: &mut Cx,
        books: &BookBuilder,
        i: usize,
        side: BookSide,
    ) -> Option<D> {
        let leg = &self.rel.legs[i];
        let book = books.get(leg.venue, &leg.market_id)?;
        let rq = self.resting.get(&(i, side));
        let levels = match side {
            BookSide::Bid => &book.bids,
            BookSide::Ask => &book.asks,
        };
        for lvl in levels {
            let p = cx.parse(&lvl.price)?;
            let mut size = cx.parse(&lvl.size)?;
            // Only ever for a price we HOLD. With nothing resting there is no
            // `rq`, every level is foreign, and a fresh quote still improves
            // over the touch exactly as before.
            if let Some(rq) = rq {
                if cx.cmp(p, rq.price) == Ordering::Equal {
                    if rq.first_at_price {
                        continue; // ours; everything else here queued behind it
                    }
                    // We joined this level. What is ahead of us stays
                    // competition — but netting still matters, because the size
                    // ahead can cancel and leave the level holding nothing but
                    // our own order, which is not something to outbid.
                    let c = cx.from_i64(rq.count);
                    size = cx.sub(size, c);
                }
            }
            if cx.is_pos(size) {
                return Some(p);
            }
        }
        None
    }

    /// Whether the quote resting on (`i`, `side`) opened its level AND somebody
    /// has queued behind it there since — the book shows more at our price than
    /// the quote we placed.
    ///
    /// Such a quote holds the front of a queue, and `target` must not reprice
    /// it to a LESS aggressive level: every order behind us would be ahead of
    /// us at the better price, which hands them the next fill. Measured on
    /// `gsrc-gsearch-1person-2026-erlhaa:ask` (2026-11-06): we rested 38 first
    /// at 0.41, a 500-lot order joined behind us, the 0.42 offer beyond us left,
    /// and `target` walked us out to 0.43, one tick inside the next foreign
    /// offer and behind those 500 lots. Their companion order then undercut us,
    /// we undercut back, the 500 joined behind again, and the cycle ran 880
    /// amends a side in 7.6 hours.
    ///
    /// A level showing no more than our own count has nobody behind us, so the
    /// quote is free to follow the competition away as before. `count` is what
    /// is still resting, because [`Quoter::on_fill`] takes filled contracts off
    /// it; against the placed size, a partly filled quote with a queue behind
    /// it would read as alone.
    fn leads_a_queue(&self, cx: &mut Cx, books: &BookBuilder, i: usize, side: BookSide) -> bool {
        let Some(rq) = self.resting.get(&(i, side)) else { return false };
        if !rq.first_at_price {
            return false;
        }
        let leg = &self.rel.legs[i];
        let Some(book) = books.get(leg.venue, &leg.market_id) else { return false };
        let levels = match side {
            BookSide::Bid => &book.bids,
            BookSide::Ask => &book.asks,
        };
        let ours = cx.from_i64(rq.count);
        for lvl in levels {
            let Some(p) = cx.parse(&lvl.price) else { return false };
            if cx.cmp(p, rq.price) == Ordering::Equal {
                let Some(size) = cx.parse(&lvl.size) else { return false };
                return cx.cmp(size, ours) == Ordering::Greater;
            }
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    fn target(
        &self,
        cx: &mut Cx,
        fees: &FeeSchedule,
        books: &BookBuilder,
        i: usize,
        side: BookSide,
        clip: i64,
        margin: Option<D>,
    ) -> Option<D> {
        let leg = &self.rel.legs[i];
        if self.suppress.contains(&(leg.market_id.clone(), side)) {
            return None; // side owned by maker-unwind — cancel/stay out
        }
        let book = books.get(leg.venue, &leg.market_id)?;
        // tick 0.01 (default Market), safety_ticks 0 => buf 0
        let cur = self.resting.get(&(i, side));
        let comp = self.touch_excl_self(cx, books, i, side);
        let configured_grid = self.price_grids.get(&leg.market_id);
        let grid = match configured_grid {
            Some(grid) => grid.as_ref()?,
            None => PriceGrid::cents(),
        };
        let explicit_grid = configured_grid.is_some();
        let tick = cx.parse_exact("0.01");
        // The clip is PRICED, not just sized: both venues round the fee on
        // the whole order (`fees.rs`), so the per-contract fee moves with the
        // clip (`arb-scenario`'s
        // `kalshi_fee_ceiling_makes_small_clips_worse_per_contract`).
        let clip = cx.from_i64(clip);
        let metas = |l: &crate::scan::RelLeg| {
            let _ = l;
            default_meta(&mut Cx::default())
        };
        if side == BookSide::Bid {
            let quote = if self.price_grids.contains_key(&leg.market_id) { maker_quote_limit } else { maker_quote };
            let mut p_max = quote(cx, fees, &self.rel, i, books, &metas, clip)?;
            if let Some(m) = margin {
                p_max = cx.sub(p_max, m); // fill must annualize >= min_apr
            }
            let comp = match comp {
                None => {
                    // hold a still-profitable quote; never invent aggression
                    return match cur {
                        Some(c) if cx.cmp(c.price, p_max) != Ordering::Greater => {
                            Some(c.price)
                        }
                        _ => None,
                    };
                }
                Some(c) => c,
            };
            if cx.cmp(p_max, comp) == Ordering::Less {
                return None; // can't get inside the competition profitably
            }
            let step = if explicit_grid { grid.above(cx, comp)? } else { cx.add(comp, tick) };
            let mut raw = cx.min(p_max, step);
            if let Some(ba) = book.asks.first() {
                let bap = cx.parse(&ba.price)?;
                let cap = if explicit_grid { grid.below(cx, bap)? } else { cx.sub(bap, tick) };
                raw = cx.min(raw, cap);
            }
            if cx.cmp(raw, comp) == Ordering::Less {
                return None; // too tight to post passively
            }
            let price = if explicit_grid { grid.floor(cx, raw)? } else { cx.quantize_cent(raw, false) };
            if cx.cmp(price, comp) == Ordering::Less {
                return None;
            }
            self.hold_the_front(cx, books, i, side, price, p_max)
        } else {
            let quote = if self.price_grids.contains_key(&leg.market_id) { maker_ask_quote_limit } else { maker_ask_quote };
            let mut p_min = quote(cx, fees, &self.rel, i, books, &metas, clip)?;
            if let Some(m) = margin {
                p_min = cx.add(p_min, m); // fill must annualize >= min_apr
            }
            let comp = match comp {
                None => {
                    return match cur {
                        Some(c) if cx.cmp(c.price, p_min) != Ordering::Less => Some(c.price),
                        _ => None,
                    };
                }
                Some(c) => c,
            };
            if cx.cmp(p_min, comp) == Ordering::Greater {
                return None;
            }
            let step = if explicit_grid { grid.below(cx, comp)? } else { cx.sub(comp, tick) };
            let mut raw = if cx.cmp(p_min, step) == Ordering::Greater { p_min } else { step };
            if let Some(bb) = book.bids.first() {
                let bbp = cx.parse(&bb.price)?;
                let floor = if explicit_grid { grid.above(cx, bbp)? } else { cx.add(bbp, tick) };
                if cx.cmp(raw, floor) == Ordering::Less {
                    raw = floor;
                }
            }
            if cx.cmp(raw, comp) == Ordering::Greater {
                return None;
            }
            let price = if explicit_grid { grid.ceil(cx, raw)? } else { cx.quantize_cent(raw, true) };
            if cx.cmp(price, comp) == Ordering::Greater {
                return None;
            }
            self.hold_the_front(cx, books, i, side, price, p_min)
        }
    }

    /// `price`, unless taking it would RETREAT a quote off the front of a queue
    /// ([`Quoter::leads_a_queue`]). Then the answer is the price that quote
    /// already rests at, for as long as that price still clears `limit`.
    ///
    /// Only the retreat is held. A `price` at least as aggressive as the
    /// resting one — an outbid answered, or no move at all — is returned as is.
    ///
    /// The held price needs no check against the far side of the book: the
    /// queue we lead is a level at that price, so an opposite touch at or
    /// through it is a locked or crossed book, and `on_book` never asks
    /// `target` about one (`crossed_reason`).
    fn hold_the_front(
        &self,
        cx: &mut Cx,
        books: &BookBuilder,
        i: usize,
        side: BookSide,
        price: D,
        limit: D,
    ) -> Option<D> {
        let Some(cur) = self.resting.get(&(i, side)) else { return Some(price) };
        // "Less aggressive than" on this side: a lower bid, a higher offer.
        let behind = match side {
            BookSide::Bid => Ordering::Less,
            BookSide::Ask => Ordering::Greater,
        };
        if cx.cmp(price, cur.price) != behind || cx.cmp(cur.price, limit) == behind.reverse() {
            return Some(price);
        }
        if self.leads_a_queue(cx, books, i, side) { Some(cur.price) } else { Some(price) }
    }

    /// CROSSED-BOOK GUARD for the maker path (audit C5, 2026-07-28).
    ///
    /// `4542e5f` put this rule into the take-take detector only. The maker path
    /// had none, and crossed Kalshi books are not microsecond artifacts.
    /// Measured by replaying data/raw/kalshi-2026-07-28.jsonl (381,632 book
    /// events, 191 markets, 906 min): 6 markets crossed at some point, 4 still
    /// crossed at end-of-tape, longest unbroken run 441 min. THREE of them are
    /// markets this engine is armed to quote — KXRATECUT-26DEC31 (441 min
    /// inverted, `xvus-fedcut-26-usfed-2026-cut`, in `config/tradable.yaml` and
    /// matched by the armed drop-in's `--rel-prefix xvus-fedcut-26`) and both
    /// legs of the `vetted_by: human` `kalshi-fed-dec26-t375-implies-t350`
    /// (T3.50 316 min inverted, T3.75 10 min locked).
    ///
    /// `maker_ask_quote` walked the phantom ask, the quote looked profitable, it
    /// rested, it got lifted — and the hedge then refused at `max_slip 0.01`
    /// because the real hedge price was never there. Naked short to resolution.
    ///
    /// BOTH leg books are checked, not just the hedge:
    ///   * the HEDGE book prices the quote (`maker_quote` walks its bids,
    ///     `maker_ask_quote` its asks) — a phantom there is a fictional price;
    ///   * the MAKER book decides where we sit (`touch_excl_self` for the
    ///     competition, plus the best-ask cap / best-bid floor below). A
    ///     phantom there can put our "passive" quote through the real touch,
    ///     which is a taker order wearing a maker's clothes.
    ///
    /// Returns the reason string, so the skip names the venue, the market and
    /// the inversion rather than joining the undifferentiated no-edge silence.
    fn crossed_reason(&self, books: &BookBuilder, i: usize) -> Option<String> {
        // maker leg first: it is the one whose market_id the operator sees in
        // this leg's place/cancel intents, so naming it first reads naturally.
        for j in [i, 1 - i] {
            let Some(leg) = self.rel.legs.get(j) else { continue };
            let Some(book) = books.get(leg.venue, &leg.market_id) else { continue };
            if let Some((bid, ask)) = book.crossing() {
                return Some(format!(
                    "crossed book {} {} bid {bid} >= ask {ask}",
                    leg.venue.as_str(),
                    leg.market_id
                ));
            }
        }
        None
    }

    /// The HEDGE leg's touch for a quote on `side` of leg `i`: its size and
    /// its price.
    ///
    /// Top of book only, because that is what the hedge IOC actually takes:
    /// counting depth we would have to walk through prices a hedge we would
    /// not want at that price.
    fn hedge_touch(
        &self,
        cx: &mut Cx,
        books: &BookBuilder,
        i: usize,
        side: BookSide,
    ) -> Option<(D, D)> {
        let hedge_leg = &self.rel.legs[1 - i];
        let b = books.get(hedge_leg.venue, &hedge_leg.market_id)?;
        let lvl = match side {
            BookSide::Bid => b.bids.first(),
            BookSide::Ask => b.asks.first(),
        }?;
        let sz = cx.parse(&lvl.size)?;
        let px = cx.parse(&lvl.price)?;
        Some((sz, px))
    }

    /// The largest clip this side may rest: what the hedge touch can absorb
    /// right now, and no more than puts [`CLIP_RISK_USD`] on either leg.
    /// `None` = do not quote this side at all.
    ///
    /// The hedge leg costs the hedge price or one minus it, and the quoted leg
    /// costs less than the other of the two: a bid that locks anything rests
    /// below the bid it would sell into, and an ask above the ask it would buy
    /// from. So the dearer of the two is priced before the quote is.
    fn hedge_clip(
        &self,
        cx: &mut Cx,
        books: &BookBuilder,
        i: usize,
        side: BookSide,
    ) -> Option<i64> {
        let (sz, px) = self.hedge_touch(cx, books, i, side)?;
        let other = cx.one_minus(px);
        let at_risk = if cx.cmp(px, other) == Ordering::Less { other } else { px };
        let budget = cx.from_i64(CLIP_RISK_USD);
        // Compared through the decimal context rather than converted to an
        // integer, so no float rounding decides a size.
        let mut fits = |k: i64| {
            let k = cx.from_i64(k);
            let risked = cx.mul(k, at_risk);
            cx.cmp(sz, k) != Ordering::Less && cx.cmp(risked, budget) != Ordering::Greater
        };
        if !fits(MIN_CLIP) {
            return None;
        }
        // Both conditions only get harder as the clip grows, so the largest
        // one that fits can be bisected for.
        let (mut lo, mut hi) = (MIN_CLIP, MAX_CLIP);
        while lo < hi {
            let mid = lo + (hi - lo + 1) / 2;
            if fits(mid) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        Some(lo)
    }

    /// Emit price exactly like Python str(Decimal) of the quantized value.
    fn px(cx: &mut Cx, p: D) -> String {
        let _ = cx;
        p.to_standard_notation_string()
    }

    /// Cancel every resting quote (kill switch / shutdown), emitting cancel
    /// intents in deterministic (leg, side) order. Mirrors Python cancel_all.
    pub fn cancel_all(&mut self, cx: &mut Cx, now: f64, intents: &mut Vec<Intent>) {
        let keys: Vec<_> = self.resting.keys().copied().collect();
        for key in &keys {
            self.last_quote_ts.remove(key);
        }
        self.cancel_keys(keys, cx, now, intents);
    }

    /// Cancel every resting quote the gate would no longer admit, at once and
    /// not after [`CAP_REFUSAL_PULL_S`]: that clock only runs for a quote trying
    /// to move, and one sitting at a good price would otherwise stay fillable
    /// past a tail cap indefinitely. It keeps `last_quote_ts`, as `on_book`'s
    /// cancel does, so the side re-enters on the requote throttle: one rest per
    /// `min_requote_s` however many fills land near the cap.
    ///
    /// It asks about what is left of each quote, which [`Quoter::on_fill`] keeps
    /// current; a quote that filled whole is already gone and draws no cancel.
    /// It cannot ask the gate's slot instead, because a superseded order's fill
    /// consumes the slot its replacement owns.
    pub fn pull_refused(&mut self, cx: &mut Cx, now: f64, intents: &mut Vec<Intent>) {
        let Some(gate) = &self.risk else { return };
        let refused = self
            .resting
            .iter()
            .filter(|(&(i, side), curq)| {
                let leg = &self.rel.legs[i];
                !gate.admits(&self.rel, leg.venue, curq.count, (&leg.market_id, side))
            })
            .map(|(&key, _)| key)
            .collect();
        self.cancel_keys(refused, cx, now, intents);
    }

    /// `qty` more contracts of the quote resting as `order_id` filled, at `now`.
    ///
    /// `count` is what is still resting, so it shrinks by what filled. And a
    /// quote that has filled at all is FIRST at its price: both venues match a
    /// price level in time order, so everything that was ahead of it there
    /// traded first, and whatever rests at that price now arrived after it.
    ///
    /// A quote that filled whole is dropped. Nothing of it rests at the venue,
    /// and kept here it would be a ghost: [`Quoter::leads_a_queue`] reads the
    /// queue that was behind it as one we still lead, and `target` holds a
    /// price no order of ours is at. The fill's `consume` has already emptied
    /// the gate's slot, so the `release` here is the same harmless call every
    /// other way a quote goes away makes.
    ///
    /// Dropping it also restarts the side's requote throttle from the fill.
    /// The hedge for those contracts is in flight against a hedge book that
    /// does not show it yet, and `hedge_clip` and the limit both read that
    /// book: re-entering on the next event would size and price a second clip
    /// off depth the first hedge is about to take, and two clips of a side
    /// could be one-legged at once where the ceiling budgets one. The side
    /// comes back `min_requote_s` after the fill.
    ///
    /// `false` for an id that is not resting here: a superseded order, a
    /// take-take or exit order, another relationship's quote.
    pub fn on_fill(&mut self, order_id: &str, qty: i64, now: f64) -> bool {
        let Some(key) =
            self.resting.iter().find(|(_, rq)| rq.order_id == order_id).map(|(&k, _)| k)
        else {
            return false;
        };
        let rq = self.resting.get_mut(&key).expect("key just found");
        rq.count -= qty;
        rq.first_at_price = true;
        if rq.count <= 0 {
            self.resting.remove(&key);
            self.refused_since.remove(&key);
            self.last_quote_ts.insert(key, now);
            if let Some(gate) = &self.risk {
                gate.release(&self.rel.id, &self.rel.legs[key.0].market_id, key.1);
            }
        }
        true
    }

    fn cancel_keys(
        &mut self,
        mut keys: Vec<(usize, BookSide)>,
        cx: &mut Cx,
        now: f64,
        intents: &mut Vec<Intent>,
    ) {
        // By the WIRE spelling, so `ask` comes before `bid` — the order these
        // cancels have always gone out in, and one the golden digest hashes.
        // `BookSide` is deliberately not `Ord` so that this cannot quietly
        // become declaration order (bid before ask) when the key stopped being
        // a string.
        keys.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.as_str().cmp(b.1.as_str())));
        for key in keys {
            let curq = self.resting.remove(&key).expect("key from keys()");
            // RELEASE. The kill switch, the feed-stale pull and `pull_refused`
            // all come through here, and capital reserved for a quote any of
            // them is pulling is capital nothing will ever spend. NOT the
            // shutdown sweep, which is venue-level and reaches no quoter; there
            // the process is exiting and the map goes with it.
            if let Some(gate) = &self.risk {
                gate.release(&self.rel.id, &self.rel.legs[key.0].market_id, key.1);
            }
            let leg = &self.rel.legs[key.0];
            intents.push(Intent::Cancel(intent::Cancel {
                cancel: leg.market_id.clone(),
                order_id: curq.order_id,
                price: Self::px(cx, curq.price),
                side: key.1,
                ts: now,
                venue: leg.venue,
            }));
            self.refused_since.remove(&key);
        }
    }

    pub fn on_book(
        &mut self,
        cx: &mut Cx,
        fees: &FeeSchedule,
        books: &BookBuilder,
        now: f64,
        next_oid: &mut u64,
        intents: &mut Vec<Intent>,
    ) {
        let leg_indices = maker_leg_indices(self.rel.rtype);
        for i in leg_indices {
            // Crossed book FIRST, before any pricing — the take-take
            // precedent's ordering ("sanity BEFORE arithmetic"). It is a
            // property of this leg's two BOOKS, not of a side, so it is asked
            // once per leg and reported once: emitting the identical reason
            // twice would double the log for no added information.
            //
            // Both sides then fall through to `target` None, which is the
            // existing cancel path, and that is deliberate: a book we can no
            // longer trust is a book we cannot leave a quote resting against.
            // (Contrast the risk gate below, which on this path cancels only
            // on DURATION — a cap refusal is a reason not to add exposure, and
            // on its own is not evidence that the resting price is wrong.)
            let crossed = self.crossed_reason(books, i);
            if let Some(reason) = &crossed {
                intents.push(Intent::Skip(intent::Skip {
                    relationship_id: Some(self.rel.id.clone()),
                    skip: vec![reason.clone()],
                    ts: now,
                }));
            }
            for side in [BookSide::Bid, BookSide::Ask] {
                let key = (i, side);
                let leg_venue = self.rel.legs[i].venue;
                let leg_market = self.rel.legs[i].market_id.clone();
                // SIZE BEFORE PRICE, because the price depends on the size.
                // `target` is `&self` and pure, so asking the hedge first only
                // reorders two reads of the same book.
                let clip = match &crossed {
                    Some(_) => None,
                    None => self.hedge_clip(cx, books, i, side),
                };
                let priced = clip.and_then(|c| self.priced(cx, fees, books, i, side, c));
                let (clip, margin) = match priced {
                    Some((_, c, m)) => (Some(c), m),
                    None => (clip, self.apr_margin),
                };
                let mut target = priced.map(|(t, _, _)| t);
                // RESTING MORE THAN THE HEDGE CAN NOW ABSORB is a legging
                // exposure, not a stale size, so it is cancelled PROMPTLY —
                // the same answer the old binary gate gave when the touch fell
                // under the flat clip, and deliberately not a resize behind the
                // requote throttle. The next book event re-posts smaller.
                //
                // Only the hedge is re-asked. The quote's own leg was inside
                // the dollar ceiling when it was sized and its price has not
                // moved since; the leg it would take at the hedge has to cost
                // no more than the ceiling still. A hedge price moving the
                // other way makes that leg cheaper, and is no reason to give
                // up the queue position.
                if let Some(count) = self.resting.get(&key).map(|curq| curq.count) {
                    let covered = self.hedge_touch(cx, books, i, side).is_some_and(|(sz, px)| {
                        let count = cx.from_i64(count);
                        let hedge_cost = match side {
                            BookSide::Bid => cx.one_minus(px),
                            BookSide::Ask => px,
                        };
                        let risked = cx.mul(count, hedge_cost);
                        let budget = cx.from_i64(CLIP_RISK_USD);
                        cx.cmp(sz, count) != Ordering::Less
                            && cx.cmp(risked, budget) != Ordering::Greater
                    });
                    if !covered {
                        target = None;
                    }
                }
                // A permissible replacement does not make the OLD price safe.
                // Pull an order that no longer clears its hedge/APR limit before
                // either the requote throttle or a replacement's risk refusal.
                if let Some(curq) = self.resting.get(&key) {
                    if !self.rests_safely(cx, fees, books, key, curq) {
                        target = None;
                    }
                }
                // toxgate (card 059ce700): a toxic (market, side) is unviable —
                // emit the skip record, cancel any resting quote, rest nothing.
                // A COVERED side whose score has gone stale gets the same
                // answer, for the same reason: it is a side the model has an
                // opinion about and we no longer know what that opinion is.
                // A side the model does not cover is unaffected either way
                // (`verdict`), and no gate installed at all is still off,
                // which is what the golden and intent replays pin.
                //
                // Both reasons are emitted per event for as long as they hold,
                // which is the `crossed book` precedent above: a persistent
                // fault that produced no record is how six hours of corruption
                // went unnoticed.
                if target.is_some() {
                    let why = match self.toxgate.as_ref() {
                        None => None,
                        // `as_str`, not `{side:?}`: these reason strings reach
                        // the intents file and the digest, and Debug would
                        // spell it `Bid`.
                        Some(t) => match t.verdict(&leg_market, side, now) {
                            ToxVerdict::Clear => None,
                            ToxVerdict::Toxic(v) => {
                                Some(format!("toxgate {} {v:.3} > {TOXGATE_MAX}", side.as_str()))
                            }
                            ToxVerdict::Untrusted { age_s } => Some(format!(
                                "toxgate feed {age_s:.0}s old > {TOXGATE_MAX_AGE} — \
                                 cannot score {}",
                                side.as_str()
                            )),
                        },
                    };
                    if let Some(why) = why {
                        intents.push(Intent::Skip(intent::Skip {
                            relationship_id: Some(self.rel.id.clone()),
                            skip: vec![why],
                            ts: now,
                        }));
                        target = None;
                    }
                }
                // `target` is Some only on the `clip.and_then` arm above.
                let mut clip = clip.unwrap_or(self.clip);
                let Some(mut target) = target else {
                    if let Some(curq) = self.resting.remove(&key) {
                        // RELEASE. This is the ordinary way a quote goes away —
                        // the book moved, the hedge thinned, the side went
                        // toxic — and it is the release path everything else
                        // funnels through, `cancel_all` included.
                        if let Some(gate) = &self.risk {
                            gate.release(&self.rel.id, &leg_market, side);
                        }
                        intents.push(Intent::Cancel(intent::Cancel {
                            cancel: leg_market,
                            order_id: curq.order_id,
                            price: Self::px(cx, curq.price),
                            side,
                            ts: now,
                            venue: leg_venue,
                        }));
                        // KEEP last_quote_ts: re-entry on this side is throttled
                        // like a reprice (card 6fb469da). Dropping it made a
                        // cancelled side re-postable on the very next book event.
                        // `refused_since` is NOT kept: it times a quote, and
                        // this one no longer exists.
                        self.refused_since.remove(&key);
                    }
                    continue;
                };
                // hysteresis: exact-match hold (deadband 0)
                //
                // Still 0, and `min_requote_s` still 15s, on purpose: both were
                // candidates for the join-behind flip `touch_excl_self`
                // documents and both are the wrong instrument for it. A band
                // wide enough to swallow a 1-tick oscillation swallows every
                // legitimate 1-tick improvement with it, and a longer throttle
                // makes the flip slower rather than rarer. Removing the reason
                // to move beats damping the move; these stay as they are.
                if let Some(curq) = self.resting.get(&key) {
                    if cx.cmp(curq.price, target) == Ordering::Equal {
                        // The book agrees with what we rest, so this quote is
                        // not stale whatever risk thinks — the pull clock
                        // restarts from the next time it drifts.
                        self.refused_since.remove(&key);
                        continue;
                    }
                }
                // requote throttle, on BOTH paths: repricing a still-profitable
                // quote AND re-entering a side we recently cancelled. Cancels stay
                // prompt (target None returns above); what this stops is the
                // re-post half of a cancel/re-post loop — on fraalb a 500-1000 lot
                // maker walks the ask down 1c at a time, we chase to our floor,
                // cancel, they pull, and we re-posted on the next event: 961 places
                // + 420 cancels in 24h on one relationship, 74% of all order
                // traffic, for ZERO fills (card 6fb469da).
                //
                // A side never quoted has NO timestamp and is never throttled. That
                // is why this is an Option check and not `unwrap_or(0.0)`: `now` is
                // TAPE time, which starts near zero, so a 0.0 default would throttle
                // the very first quote of every side.
                //
                // A quote that FILLED WHOLE restarts this clock from the fill
                // (`on_fill`), so its side waits out a full window while the
                // hedge for those contracts lands.
                if let Some(&last) = self.last_quote_ts.get(&key) {
                    if now - last < self.min_requote_s {
                        continue;
                    }
                }
                // SWEEP HOLD (`hold_after_sweep`): open nothing on a side a
                // taker has just swept. Only a slot with nothing in `resting`
                // is held, so a quote already there is repriced here, and
                // pulled by the cap-refusal clock below, as if there were no
                // hold. It sits above the risk gate, so an order that is not
                // going out reserves no capital.
                if !self.resting.contains_key(&key)
                    && self.swept.get(&(leg_market.clone(), side)).is_some_and(|&t| now < t)
                {
                    intents.push(Intent::Skip(intent::Skip {
                        relationship_id: Some(self.rel.id.clone()),
                        skip: vec![format!("sweep hold {}", side.as_str())],
                        ts: now,
                    }));
                    continue;
                }
                // RISK (quoter.py:302). Consulted BEFORE the cancel below, and
                // that ordering is the point: a rejected REPLACEMENT leaves the
                // existing quote resting instead of pulling a good one to make
                // room for an order risk will not allow. Emits a `skip` intent
                // naming the breached caps.
                //
                // ...but only for CAP_REFUSAL_PULL_S. Reaching this line means
                // the quoter wants to MOVE this price (hysteresis and throttle
                // are both behind us), and a refusal that persists leaves the
                // old price resting and fillable forever: the refusal never
                // touches `last_quote_ts`, so every later book event lands here
                // too.
                //
                // Live on the armed engine, measured 2026-07-29T09:53 (the file
                // is still growing): 354,961 `class cap` skips over 11h55m,
                // longest UNBROKEN run 152,914 (00:53:50 -> 02:44:15), last
                // place 00:53:50, last cancel 22:05:00 — 11h48m in which the
                // engine refused continuously and cancelled nothing. The runs
                // are broken only by other skips, 27,038 of them `crossed book`
                // on KXRATECUT-26DEC31; that path (`crossed` above) forces
                // `target` None and cancels unconditionally, which is why the
                // live blast radius is smaller than the skip count suggests —
                // the market generating most of the interleaving is one where
                // nothing was left resting anyway.
                //
                // WHAT THIS FIXES, precisely: a quote resting at a price the
                // quoter has REJECTED. It does not, and cannot, stop a fill on
                // a correctly-priced quote from carrying exposure past a
                // breached cap — such a quote is held by the hysteresis check
                // above and never reaches this line. `pull_refused` takes those
                // off, on the fill that moved the exposure.
                //
                // "The cap refuses more exposure" and "this resting price is
                // stale" are different facts, and this path acts on the second,
                // which is what the duration measures. A cancel is a REDUCTION
                // of exposure, which no cap has an interest in refusing.
                if let Some(gate) = &self.risk {
                    let mut v = gate.check(
                        &self.rel,
                        self.rel.legs[i].venue,
                        clip,
                        // What this quote will rest on, so the gate can hold
                        // the capital until it fills or comes off.
                        Some((&leg_market, side)),
                    );
                    // A TOPIC WITH ROOM FOR LESS THAN A CLIP IS A THROTTLE, NOT
                    // A CLIFF — and until now it was a cliff. `config/topics.yaml`
                    // states the invariant in its own header ("EVERY BUDGET
                    // CLEARS `deployed + 2 * clip`... a headroom smaller than one
                    // clip does not slow a topic down, it FREEZES it") and then
                    // asks a human to maintain it by hand, which is not
                    // maintainable: the 2026-08-19 re-size satisfied it, the
                    // fills of 2026-08-20..23 spent the slack, and by 08-24
                    // `nobel-peace-26` was frozen at 189/196 — refused 3,564
                    // times for a clip of 25 against 7 contracts of room it
                    // would gladly have taken.
                    //
                    // So the CODE clamps instead. Re-priced, not merely
                    // re-checked: "SIZE BEFORE PRICE, because the price depends
                    // on the size" holds here too, and resting a 7-lot order at
                    // the price computed for 25 would quote a size we never
                    // priced.
                    //
                    // SIZING DOWN CANNOT TURN A REFUSAL INTO AN UNSAFE ALLOW:
                    // the second call is the SAME full check — every cap, the
                    // balances, the kill switch — just at a smaller notional.
                    // Only a check that ALLOWS reserves, and at most one of
                    // these two ever does.
                    //
                    // Only when nothing is resting on this slot. A quote already
                    // on the book that the caps have turned against is the
                    // refuse-then-pull case below, which is about withdrawing
                    // exposure rather than placing less of it.
                    if !v.allowed && !self.resting.contains_key(&key) {
                        if let Some(room) = v.topic_headroom {
                            let smaller = room.min(clip);
                            if smaller >= MIN_CLIP && smaller < clip {
                                if let Some(t) =
                                    self.target(cx, fees, books, i, side, smaller, margin)
                                {
                                    let v2 = gate.check(
                                        &self.rel,
                                        self.rel.legs[i].venue,
                                        smaller,
                                        Some((&leg_market, side)),
                                    );
                                    if v2.allowed {
                                        clip = smaller;
                                        target = t;
                                        v = v2;
                                    }
                                }
                            }
                        }
                    }
                    if !v.allowed {
                        intents.push(Intent::Skip(intent::Skip {
                            relationship_id: Some(self.rel.id.clone()),
                            skip: v.reasons,
                            ts: now,
                        }));
                        let since = *self.refused_since.entry(key).or_insert(now);
                        // At most ONE cancel per resting quote, and it is
                        // `resting.remove` that bounds it, not the delay above:
                        // only a place refills `resting`, and that needs the
                        // gate to ALLOW (clearing the clock below). So a jam
                        // that never lifts costs one cancel per side however
                        // many events it spans.
                        if now - since >= CAP_REFUSAL_PULL_S {
                            if let Some(curq) = self.resting.remove(&key) {
                                // RELEASE, and this is the release path that
                                // matters most: the quote is being pulled
                                // BECAUSE the caps are jammed, so its capital
                                // is the headroom the next quote needs. The
                                // refusal above reserved nothing (only an
                                // ALLOWED check does), so what comes back here
                                // is the reservation the PLACE took.
                                gate.release(&self.rel.id, &leg_market, side);
                                intents.push(Intent::Cancel(intent::Cancel {
                                    cancel: leg_market,
                                    order_id: curq.order_id,
                                    price: Self::px(cx, curq.price),
                                    side,
                                    ts: now,
                                    venue: leg_venue,
                                }));
                                // `last_quote_ts` is left alone, but do NOT
                                // read that as a re-entry throttle the way the
                                // unviable-quote cancel above gets one. That
                                // cancel sits BEFORE the throttle; this one is
                                // past it, so reaching here already proved
                                // `now >= last + min_requote_s` and the pull is
                                // a further CAP_REFUSAL_PULL_S after that. Once
                                // the cap lifts this side re-posts on the next
                                // book event, which is what we want: the quote
                                // came off for want of headroom, not because
                                // the venue was churning us.
                                self.refused_since.remove(&key);
                            }
                        }
                        continue;
                    }
                    self.refused_since.remove(&key);
                }
                // Did this price IMPROVE on the competition, or JOIN it? Asked
                // here, against the same book and the same `resting` state
                // `target` was computed from, because it is only answerable
                // before the order exists: `target` sits strictly inside `comp`
                // when it opens a level and exactly ON it when the profitable
                // limit could not afford the tick. Equality is therefore the
                // whole test, and no second reading of the book can recover it
                // once we are one of the orders at that price.
                let first_at_price = match self.touch_excl_self(cx, books, i, side) {
                    Some(c) => cx.cmp(c, target) != Ordering::Equal,
                    None => true, // nobody else on this side at all
                };
                let mut replaced: Option<(String, String)> = None;
                if let Some(curq) = self.resting.remove(&key) {
                    replaced = Some((curq.order_id, Self::px(cx, curq.price)));
                }
                *next_oid += 1;
                let oid = format!("m{}", *next_oid);
                let price_s = Self::px(cx, target);
                let (replaces, old_price) = match replaced {
                    Some((roid, oldp)) => (Some(roid), Some(oldp)),
                    None => (None, None),
                };
                intents.push(Intent::Place(intent::Place {
                    count: clip,
                    old_price,
                    order_id: oid.clone(),
                    place: leg_market,
                    price: price_s,
                    replaces,
                    // The quoter rests post-only GTC makers and nothing else:
                    // no retry chain, no strategy tag, never a taker.
                    retry: None,
                    side,
                    tag: None,
                    taker: false,
                    ts: now,
                    venue: leg_venue,
                }));
                self.resting.insert(
                    key,
                    RestingQuote { order_id: oid, price: target, count: clip, first_at_price },
                );
                self.last_quote_ts.insert(key, now);
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests_support {
    use super::*;
    use crate::model::Level;
    use crate::scan::RelLeg;

    pub(crate) fn lvl(p: &str, s: &str) -> Level {
        Level { price: p.into(), size: s.into() }
    }

    /// The fixture from tests/test_intent_replay.py: a cross-venue pair whose
    /// Kalshi bid funds a PM-US maker YES-bid one tick inside.
    pub(crate) fn fixture() -> (Cx, FeeSchedule, BookBuilder, Quoter) {
        let mut cx = Cx::default();
        let fees = FeeSchedule::new(&mut cx);
        let mut bb = BookBuilder::new();
        // K deep bid 0.60 => hedging NO costs 0.40
        bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.60", "500")],
                          vec![lvl("0.99", "1")], 1, 1_000_000_000, None);
        let rel = Rel {
            id: "xv-test".into(),
            rtype: RelType::CrossVenueEquivalent,
            tranche: "head".into(),
            legs: vec![
                RelLeg { venue: Venue::Kalshi, market_id: "K".into() },
                RelLeg { venue: Venue::PolymarketUs, market_id: "P".into() },
            ],
        };
        (cx, fees, bb, Quoter::new(rel))
    }

    pub(crate) fn pm_bid(bb: &mut BookBuilder, px: &str, seq: u64, ts_ns: i64) {
        bb.apply_snapshot(Venue::PolymarketUs, "P", vec![lvl(px, "500")],
                          vec![lvl("0.99", "1")], seq, ts_ns, None);
    }

    /// The place on `market`, or None. These assertions used to be substring
    /// matches on the emitted line (`i.contains(r#""place":"P""#)`), which was
    /// the only handle the tests had when an intent WAS a string.
    pub(crate) fn place_on<'a>(intents: &'a [Intent], market: &str) -> Option<&'a intent::Place> {
        intents.iter().find_map(|i| match i {
            Intent::Place(p) if p.place == market => Some(p),
            _ => None,
        })
    }

    pub(crate) fn cancel_on<'a>(intents: &'a [Intent], market: &str) -> Option<&'a intent::Cancel> {
        intents.iter().find_map(|i| match i {
            Intent::Cancel(c) if c.cancel == market => Some(c),
            _ => None,
        })
    }

    pub(crate) fn any_place(intents: &[Intent]) -> bool {
        intents.iter().any(|i| matches!(i, Intent::Place(_)))
    }

    pub(crate) fn any_cancel(intents: &[Intent]) -> bool {
        intents.iter().any(|i| matches!(i, Intent::Cancel(_)))
    }

    pub(crate) fn skips(intents: &[Intent]) -> Vec<String> {
        intents
            .iter()
            .filter_map(|i| match i {
                Intent::Skip(s) => Some(s.skip.join("; ")),
                _ => None,
            })
            .collect()
    }

    /// `now` is TAPE time, which starts near zero. A side that has never been
    /// quoted has no timestamp and must not be throttled — an `unwrap_or(0.0)`
    /// default would suppress the very first quote of every side.
    #[test]
    fn the_first_quote_of_a_side_is_never_throttled() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0u64;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        // tape time 2.0 is well inside min_requote_s (15.0)
        q.on_book(&mut cx, &fees, &bb, 2.0, &mut oid, &mut intents);
        assert_eq!(intents.len(), 1, "first quote suppressed: {intents:?}");
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");
    }

    /// A swept side opens nothing until its hold runs out, and says why. The
    /// hold is for that side of that market: two others, still running, are
    /// not in its way.
    #[test]
    fn a_swept_side_opens_nothing_until_the_hold_runs_out() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let (mut oid, mut intents) = (0u64, Vec::new());
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.hold_after_sweep("P", BookSide::Ask, 1e9);
        q.hold_after_sweep("K", BookSide::Bid, 1e9);
        q.hold_after_sweep("P", BookSide::Bid, 4.0);
        q.on_book(&mut cx, &fees, &bb, 3.9, &mut oid, &mut intents);
        assert!(!any_place(&intents), "{intents:?}");
        assert_eq!(skips(&intents), vec!["sweep hold bid"]);

        intents.clear();
        q.on_book(&mut cx, &fees, &bb, 4.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");
        assert!(skips(&intents).is_empty(), "{intents:?}");
    }

    /// A hold is for a side with nothing resting on it. A quote already there
    /// reprices through one, as it would with no hold at all.
    #[test]
    fn a_sweep_hold_leaves_a_resting_quote_to_reprice() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let (mut oid, mut intents) = (0u64, Vec::new());
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 2.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.price.as_str()), Some("0.31"));

        // Outbid, and past the requote throttle.
        pm_bid(&mut bb, "0.35", 2, 20_000_000_000);
        q.hold_after_sweep("P", BookSide::Bid, 22.0);
        intents.clear();
        q.on_book(&mut cx, &fees, &bb, 20.0, &mut oid, &mut intents);
        let moved = place_on(&intents, "P").expect("the reprice");
        assert_eq!((moved.price.as_str(), moved.old_price.as_deref()), ("0.36", Some("0.31")));
        assert!(skips(&intents).is_empty(), "{intents:?}");
    }

    #[test]
    fn subcent_grid_quotes_both_sides_and_missing_metadata_pulls() {
        for side in [BookSide::Bid, BookSide::Ask] {
            let (mut cx, fees, mut bb, mut q) = fixture();
            bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.041", "500")],
                vec![lvl("0.047", "500")], 1, 1, None);
            let (bid, ask) = if side == BookSide::Bid { ("0.20", "0.99") } else { ("0.001", "0.01") };
            bb.apply_snapshot(Venue::PolymarketUs, "P", vec![lvl(bid, "500")],
                vec![lvl(ask, "500")], 1, 1, None);
            let grid = PriceGrid::from_ranges(&[("0".into(), "1".into(), "0.001".into())]).unwrap();
            q.set_price_grid("K", Some(grid));
            let mut oid = 0;
            let mut intents = Vec::new();
            q.on_book(&mut cx, &fees, &bb, 1000.0, &mut oid, &mut intents);
            let placed = place_on(&intents, "K").expect("a sub-cent spread is quotable");
            assert_eq!(placed.side, side);
            assert_eq!(placed.price, if side == BookSide::Bid { "0.042" } else { "0.046" });
            q.set_price_grid("K", None);
            intents.clear();
            q.on_book(&mut cx, &fees, &bb, 1001.0, &mut oid, &mut intents);
            assert!(cancel_on(&intents, "K").is_some(), "metadata loss cancels immediately");
            assert!(place_on(&intents, "K").is_none());
        }
    }

    #[test]
    fn unsafe_resting_prices_cancel_inside_the_requote_throttle_on_both_sides() {
        for side in [BookSide::Bid, BookSide::Ask] {
            let (mut cx, fees, mut bb, mut q) = fixture();
            q.set_apr(&mut cx, 18.0, Some(0.6));
            pm_bid(&mut bb, "0.30", 1, 1);
            if side == BookSide::Ask {
                bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.01", "500")],
                    vec![lvl("0.40", "500")], 1, 1, None);
                bb.apply_snapshot(Venue::PolymarketUs, "P", vec![lvl("0.01", "500")],
                    vec![lvl("0.70", "500")], 1, 1, None);
            }
            let mut oid = 0;
            let mut intents = Vec::new();
            q.on_book(&mut cx, &fees, &bb, 1000.0, &mut oid, &mut intents);
            let first = place_on(&intents, "P").expect("initial quote").clone();
            assert_eq!(first.side, side);
            if side == BookSide::Bid {
                bb.apply_snapshot(Venue::PolymarketUs, "P",
                    vec![lvl(&first.price, "25"), lvl("0.10", "500")],
                    vec![lvl("0.99", "500")], 2, 2, None);
            } else {
                bb.apply_snapshot(Venue::PolymarketUs, "P", vec![lvl("0.01", "500")],
                    vec![lvl(&first.price, "25"), lvl("0.90", "500")], 2, 2, None);
            }
            intents.clear();
            q.on_book(&mut cx, &fees, &bb, 1001.0, &mut oid, &mut intents);
            assert!(cancel_on(&intents, "P").is_none(), "safe quote keeps its queue position");
            let (bid, ask) = if side == BookSide::Bid { ("0.30", "0.99") } else { ("0.01", "0.70") };
            bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl(bid, "500")],
                vec![lvl(ask, "500")], 2, 2, None);
            intents.clear();
            q.on_book(&mut cx, &fees, &bb, 1002.0, &mut oid, &mut intents);
            assert_eq!(cancel_on(&intents, "P").expect("unsafe quote must cancel NOW").order_id,
                first.order_id);
            assert!(place_on(&intents, "P").is_none(), "re-entry still respects the throttle");
        }
    }

    /// An amend is ONE intent carrying `replaces` — Python performed the cancel
    /// inline through the gateway and used `replaces` only to label the activity
    /// feed, so the intent stream never contained it and the parity harness
    /// pins that. The executor therefore has to turn `replaces` into a real
    /// cancel: `arb-trader`'s `intent_actions` does, and this pins the contract
    /// it depends on. Until 2026-07-28 nothing did, and every superseded quote
    /// stayed resting at a price the quoter had already moved away from.
    #[test]
    fn a_reprice_names_the_order_it_replaces() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0u64;
        let mut intents = Vec::new();

        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(intents.len(), 1, "{intents:?}");
        let first = place_on(&intents, "P").expect("the entry place");
        assert!(first.replaces.is_none(), "an entry replaces nothing");
        let (old_oid, old_px) = (first.order_id.clone(), first.price.clone());

        // past min_requote_s, with a book that wants a different price
        intents.clear();
        pm_bid(&mut bb, "0.34", 2, 130_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);

        assert_eq!(intents.len(), 1, "an amend is ONE intent, not a cancel + a place");
        let reprice = place_on(&intents, "P").expect("the reprice");
        assert_eq!(reprice.replaces.as_ref(), Some(&old_oid));
        assert_eq!(reprice.old_price.as_ref(), Some(&old_px));
        assert_ne!(reprice.order_id, old_oid, "the replacement is a new order id");
    }

    /// The toxgate's skip reason is an emitted byte string: it lands in
    /// `intents.jsonl` and in the golden digest. `side` is a `BookSide` now, so
    /// the format has to ask for `as_str()` — `{side}` would not compile and
    /// `{side:?}` would compile and silently write `Bid`.
    #[test]
    fn a_toxic_side_skips_by_its_wire_spelling() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        q.set_toxgate(Some(Arc::new(Toxgate {
            ts: 100.0,
            markets: HashMap::from([(
                "P".to_string(),
                HashMap::from([("bid".to_string(), 0.05)]),
            )]),
        })));
        let mut oid = 0u64;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);

        assert_eq!(skips(&intents), vec!["toxgate bid 0.050 > 0.03"]);
        assert!(!any_place(&intents), "a toxic side rests nothing: {intents:?}");
    }

    /// A feed with a score for this side, `age` seconds behind `now`.
    fn aged_gate(age: f64, score: f64) -> Arc<Toxgate> {
        Arc::new(Toxgate {
            ts: 100.0 - age,
            markets: HashMap::from([(
                "P".to_string(),
                HashMap::from([("bid".to_string(), score)]),
            )]),
        })
    }

    /// **A stale opinion on a covered side is not a permit.**
    ///
    /// `Toxgate` carries one `ts`, captured when the file was read. Nothing
    /// reloaded it, and `score` answered a feed older than TOXGATE_MAX_AGE with
    /// `None` — the same answer as "this market is not listed", i.e. quote
    /// freely. So an installed gate gated for exactly two minutes and then
    /// silently stopped, forever.
    ///
    /// The score here is 0.001, WELL under `TOXGATE_MAX`: what is refused is
    /// not this number but our right to still be relying on it.
    #[test]
    fn a_stale_score_blocks_instead_of_permitting() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        q.set_toxgate(Some(aged_gate(TOXGATE_MAX_AGE + 1.0, 0.001)));
        let mut oid = 0u64;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);

        assert!(!any_place(&intents), "a stale opinion must not permit: {intents:?}");
        assert!(
            skips(&intents).iter().any(|s| s.contains("toxgate feed 121s old")),
            "and it must say the AGE is what refused: {intents:?}"
        );
    }

    /// The boundary, both directions, same side and same score: one second
    /// inside TOXGATE_MAX_AGE quotes normally, one second outside does not. So
    /// the refusal above is the age and nothing else.
    #[test]
    fn a_score_inside_the_max_age_still_quotes() {
        for (age, want_place) in [(TOXGATE_MAX_AGE - 1.0, true), (TOXGATE_MAX_AGE + 1.0, false)] {
            let (mut cx, fees, mut bb, mut q) = fixture();
            q.set_toxgate(Some(aged_gate(age, 0.001)));
            let mut oid = 0u64;
            let mut intents = Vec::new();
            pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
            q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
            assert_eq!(any_place(&intents), want_place, "age {age}: {intents:?}");
        }
    }

    /// **A `ts` in the future is a gate frozen OPEN.**
    ///
    /// `now - ts` was tested one-sidedly, so a forward-corrupted timestamp — a
    /// writer that starts emitting milliseconds is enough — makes the feed
    /// permanently current: `tox_tick` never reports it, the staleness gauge
    /// never sets, and every scored side is waved through on a number nobody
    /// is updating. That is this PR's own defect reached from the other side,
    /// which is why the bound is two-sided and why the slack is seconds.
    #[test]
    fn a_feed_stamped_far_in_the_future_is_untrusted_not_permanently_current() {
        // Milliseconds mistaken for seconds: ts ~1000x `now`.
        let ms = Toxgate {
            ts: 100.0 * 1000.0,
            markets: HashMap::from([(
                "P".to_string(),
                HashMap::from([("bid".to_string(), 0.001)]),
            )]),
        };
        assert!(
            matches!(ms.verdict("P", BookSide::Bid, 100.0), ToxVerdict::Untrusted { .. }),
            "a far-future ts must not read as current"
        );
        // ...but ordinary jitter between two processes on one machine does not
        // pull the book: inside the skew slack it is still a usable score.
        let jitter = Toxgate {
            ts: 100.0 + TOXGATE_MAX_SKEW / 2.0,
            markets: HashMap::from([(
                "P".to_string(),
                HashMap::from([("bid".to_string(), 0.001)]),
            )]),
        };
        assert_eq!(jitter.verdict("P", BookSide::Bid, 100.0), ToxVerdict::Clear);
    }

    /// **PROPORTIONALITY — the side the model never covered keeps quoting.**
    ///
    /// The age check used to come first, which made a stale feed withhold
    /// every side in the book. But this feed is Kalshi-only by construction:
    /// across the 40 quoting relationships' 80 legs, 42 are Kalshi (35 scored)
    /// and 38 are Polymarket / PM-US — 0 of which this model has EVER scored.
    /// Age-first withheld those 38 for no safety gain whatsoever.
    ///
    /// The fixture quotes market `P`, which the document below does not carry.
    /// Same three-day-stale feed as the test above; opposite answer, because
    /// silence from a model is not a refusal by it.
    #[test]
    fn a_stale_feed_does_not_withhold_a_side_it_never_scored() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        q.set_toxgate(Some(Arc::new(Toxgate {
            ts: 100.0 - 3.0 * 86_400.0,
            markets: HashMap::from([(
                // a Kalshi ticker, the only venue this feed carries
                "KXALIENS-27".to_string(),
                HashMap::from([("bid".to_string(), 0.0584)]),
            )]),
        })));
        let mut oid = 0u64;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);

        assert!(any_place(&intents), "an unscored side must keep quoting: {intents:?}");
        assert!(skips(&intents).is_empty(), "and raise nothing: {intents:?}");
    }

    /// The parser both binaries load the research file through. It was written
    /// out longhand in `arb-intent` with `ts` defaulting to 0.0 on a document
    /// that has none — which, now that age is what refuses, would read as a
    /// feed from 1970 rather than as an unreadable one. Here it is `None`, and
    /// the caller decides what an unreadable feed means.
    #[test]
    fn the_feed_parser_refuses_a_document_with_no_timestamp() {
        let good = Toxgate::from_json(
            r#"{"ts": 1785079574.72, "markets": {"K1": {"bid": 0.0822, "ask": 0.01}}}"#,
        )
        .expect("a well-formed feed");
        assert_eq!(good.ts, 1785079574.72);
        assert_eq!(
            good.verdict("K1", BookSide::Bid, 1785079574.72),
            ToxVerdict::Toxic(0.0822)
        );
        assert_eq!(good.verdict("K1", BookSide::Ask, 1785079574.72), ToxVerdict::Clear);
        // An uncovered market is Clear even three days on — the lookup runs
        // before the age check, deliberately.
        let old = 1785079574.72 + 3.0 * 86_400.0;
        assert_eq!(good.verdict("nope", BookSide::Bid, old), ToxVerdict::Clear);
        assert!(matches!(
            good.verdict("K1", BookSide::Bid, old),
            ToxVerdict::Untrusted { .. }
        ));

        assert!(Toxgate::from_json(r#"{"markets": {}}"#).is_none(), "no ts");
        assert!(Toxgate::from_json("not json").is_none());
    }

    /// card 6fb469da (the fraalb sawtooth): the throttle applies to RE-ENTRY
    /// after a cancel, not just to repricing a resting quote.
    #[test]
    fn re_entry_after_a_cancel_is_throttled_then_allowed() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0u64;

        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(intents.len(), 1, "expected the entry place: {intents:?}");

        // K bid collapses => the PM maker quote is unviable => prompt cancel
        intents.clear();
        bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.30", "500")],
                          vec![lvl("0.99", "1")], 2, 101_000_000_000, None);
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(),
                "cancel must stay prompt: {intents:?}");

        // K recovers 1s later: viable again, but re-entry is inside the throttle
        intents.clear();
        bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.60", "500")],
                          vec![lvl("0.99", "1")], 3, 102_000_000_000, None);
        q.on_book(&mut cx, &fees, &bb, 102.0, &mut oid, &mut intents);
        assert!(intents.is_empty(), "re-entry must be throttled: {intents:?}");

        // past min_requote_s from the last placement, re-entry is allowed
        intents.clear();
        pm_bid(&mut bb, "0.30", 2, 120_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 120.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some(),
                "re-entry must resume after the throttle: {intents:?}");
    }
}

#[cfg(test)]
mod risk_gate_tests {
    use super::tests_support::*;
    use super::*;

    /// Allows or refuses unconditionally, and RECORDS what was reserved and
    /// released against it — the quoter owns both calls, so this is where the
    /// pairing is pinned.
    struct Always {
        allow: std::sync::atomic::AtomicBool,
        slots: std::sync::Mutex<Vec<String>>,
    }

    impl Always {
        fn new(allow: bool) -> std::sync::Arc<Always> {
            std::sync::Arc::new(Always {
                allow: std::sync::atomic::AtomicBool::new(allow),
                slots: std::sync::Mutex::new(Vec::new()),
            })
        }

        fn allows(&self) -> bool {
            self.allow.load(std::sync::atomic::Ordering::Relaxed)
        }

        /// Flip the verdict on a gate the quoter already holds — the caps
        /// filling up under a quote that is already resting, which is the only
        /// way to reserve first and refuse afterwards.
        fn set(&self, allow: bool) {
            self.allow.store(allow, std::sync::atomic::Ordering::Relaxed);
        }

        fn log(&self) -> Vec<String> {
            self.slots.lock().expect("slots").clone()
        }
    }

    impl RiskGate for Always {
        fn admits(
            &self,
            _rel: &Rel,
            _venue: Venue,
            _notional: i64,
            _rests_on: (&str, BookSide),
        ) -> bool {
            self.allows()
        }

        fn check(
            &self,
            _rel: &Rel,
            _venue: Venue,
            _notional: i64,
            rests_on: Option<(&str, BookSide)>,
        ) -> RiskVerdict {
            let allow = self.allows();
            if allow {
                if let Some((m, s)) = rests_on {
                    self.slots.lock().expect("slots").push(format!("+{m}/{}", s.as_str()));
                }
            }
            RiskVerdict {
                allowed: allow,
                reasons: if allow { vec![] } else { vec!["per-relationship tail cap".into()] },
                // This stub refuses on the TAIL cap, which the resize does not
                // read: `None` is "no topic budget applies", so the existing
                // tests keep asserting the plain refuse-and-pull behaviour.
                topic_headroom: None,
            }
        }

        fn release(&self, _rel_id: &str, market_id: &str, side: BookSide) {
            self.slots.lock().expect("slots").push(format!("-{market_id}/{}", side.as_str()));
        }
    }

    /// No gate = always allow. The golden and intent replays run this way; risk
    /// is not part of the decision contract they pin.
    #[test]
    fn no_gate_means_always_allow() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(intents.len(), 1);
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");
    }

    /// A partial fill leaves the slot reserved, because the rest still rests;
    /// the fill that empties the quote releases it.
    #[test]
    fn a_fill_releases_the_slot_only_when_it_empties_the_quote() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let gate = Always::new(true);
        q.set_risk(Some(gate.clone()));
        let (mut oid, mut intents) = (0, Vec::new());
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        let p = place_on(&intents, "P").expect("a place");
        let (order, n) = (p.order_id.clone(), p.count);
        assert_eq!(gate.log(), ["+P/bid"]);

        assert!(q.on_fill(&order, n - 1, 110.0));
        assert_eq!(gate.log(), ["+P/bid"], "released a slot still resting");
        assert!(q.on_fill(&order, 1, 111.0));
        assert_eq!(gate.log(), ["+P/bid", "-P/bid"]);
    }

    /// A refused ENTRY places nothing and says why.
    #[test]
    fn a_refused_entry_emits_a_skip_naming_the_reasons() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        q.set_risk(Some(Always::new(false)));
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);

        assert_eq!(intents.len(), 1, "{intents:?}");
        let why = skips(&intents);
        assert_eq!(why.len(), 1, "{intents:?}");
        assert!(why[0].contains("tail cap"), "{why:?}");
        assert!(place_on(&intents, "P").is_none(), "nothing may be placed: {intents:?}");
        assert_eq!(oid, 0, "a refused order must not consume an order id");
    }

    /// THE ordering property (quoter.py:302): risk is consulted BEFORE the
    /// cancel, so refusing a REPLACEMENT leaves the existing quote resting.
    /// Checking after the cancel would pull a good quote to make room for an
    /// order risk was never going to allow.
    #[test]
    fn a_refused_replacement_leaves_the_existing_quote_resting() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0;
        let mut intents = Vec::new();

        // entry lands while risk still allows
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");

        // now risk refuses, and the book moves enough to want a reprice
        q.set_risk(Some(Always::new(false)));
        intents.clear();
        pm_bid(&mut bb, "0.34", 2, 130_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);

        assert!(!skips(&intents).is_empty(), "expected a skip: {intents:?}");
        assert!(
            cancel_on(&intents, "P").is_none(),
            "the resting quote must NOT be pulled: {intents:?}"
        );
    }

    /// After a fill moves the exposure, a quote the gate no longer admits comes
    /// off at once, with no book event and no pull delay, and gives its slot back.
    #[test]
    fn pull_refused_cancels_a_refused_quote_and_releases_its_slot() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0;
        let mut intents = Vec::new();
        let gate = Always::new(true);
        q.set_risk(Some(gate.clone()));
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");

        intents.clear();
        q.pull_refused(&mut cx, 100.0, &mut intents);
        assert!(intents.is_empty(), "the gate still admits it: {intents:?}");

        gate.set(false);
        q.pull_refused(&mut cx, 100.0, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "{intents:?}");
        assert!(gate.log().iter().any(|l| l.starts_with('-')), "{:?}", gate.log());

        intents.clear();
        q.pull_refused(&mut cx, 100.0, &mut intents);
        assert!(intents.is_empty(), "one cancel per quote: {intents:?}");
    }

    /// A pulled side comes back on the requote throttle. Without that, every
    /// sibling near a cap re-rests on its next book event and the next fill
    /// pulls them all again, two venue calls per quote per fill.
    #[test]
    fn a_pulled_side_re_enters_on_the_requote_throttle() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0;
        let mut intents = Vec::new();
        let gate = Always::new(true);
        q.set_risk(Some(gate.clone()));
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");

        gate.set(false);
        q.pull_refused(&mut cx, 101.0, &mut intents);
        gate.set(true);
        intents.clear();
        q.on_book(&mut cx, &fees, &bb, 102.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_none(), "inside the throttle: {intents:?}");

        q.on_book(&mut cx, &fees, &bb, 116.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");
    }

    /// An order a sweep hold withholds never reaches the gate, so it reserves
    /// nothing. The order that follows the hold reserves once.
    #[test]
    fn an_order_a_sweep_hold_withholds_reserves_nothing() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let (mut oid, mut intents) = (0u64, Vec::new());
        let gate = Always::new(true);
        q.set_risk(Some(gate.clone()));
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.hold_after_sweep("P", BookSide::Bid, 4.0);
        q.on_book(&mut cx, &fees, &bb, 3.0, &mut oid, &mut intents);
        assert!(!any_place(&intents), "{intents:?}");
        assert!(gate.log().is_empty(), "{:?}", gate.log());

        q.on_book(&mut cx, &fees, &bb, 4.0, &mut oid, &mut intents);
        assert_eq!(gate.log(), ["+P/bid"]);
    }

    /// **A cap that stays breached must PULL the quote it has frozen.**
    ///
    /// The refusal above `continue`s past the cancel/replace block, and it is
    /// reached exactly when the quoter has decided the resting price is WRONG
    /// (hysteresis and throttle are both behind it). Nothing there touches
    /// `last_quote_ts`, so once the cap is breached every later book event lands
    /// on the same `continue` and the old price rests forever. Live on the armed
    /// engine, measured 2026-07-29T09:53: 354,961 `class cap` skips over 11h55m,
    /// longest unbroken run 152,914, last place 00:53:50, last cancel 22:05:00 —
    /// 11h48m refusing continuously and cancelling nothing. A counterparty
    /// hitting one of those quotes buys a basket whose hedge has moved, and the
    /// fill takes exposure past the cap that was refusing every new order.
    ///
    /// The first refusal still holds the quote (that is the test below this
    /// one's job); what changes is that the refusal is no longer allowed to
    /// hold it indefinitely.
    #[test]
    fn a_cap_refusal_that_outlives_the_pull_delay_pulls_the_stale_quote() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        let (roid, rpx) = {
            let p = place_on(&intents, "P").expect("the entry place");
            (p.order_id.clone(), p.price.clone())
        };

        // capital is now fully deployed: the class cap refuses everything
        q.set_risk(Some(Always::new(false)));

        // the hedge drifts and the resting price stops clearing the edge. The
        // FIRST refusal could still be a blip between a fill and its offset, so
        // the quote stays — see the anti-churn test below.
        intents.clear();
        pm_bid(&mut bb, "0.34", 2, 130_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(!skips(&intents).is_empty(), "expected the cap skip: {intents:?}");
        assert!(
            cancel_on(&intents, "P").is_none(),
            "a single refusal must not pull: {intents:?}"
        );

        // ...the same refusal one pull-delay later is not a blip.
        intents.clear();
        pm_bid(&mut bb, "0.34", 3, 160_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 130.0 + CAP_REFUSAL_PULL_S, &mut oid, &mut intents);
        let c = cancel_on(&intents, "P").expect("the frozen quote must be pulled");
        assert_eq!(c.order_id, roid, "and it must name the resting order: {intents:?}");
        assert_eq!(c.price, rpx);
        assert!(!any_place(&intents), "the cap still refuses a replacement: {intents:?}");
    }

    /// **The cap refusing MORE exposure is not evidence this price is stale.**
    ///
    /// The two facts the old code conflated. The clock the test above runs is a
    /// clock on being MISPRICED under refusal, so a book that comes back to what
    /// we rest restarts it: at that moment the quote is exactly the quote the
    /// quoter would post, and pulling it would be pure churn.
    #[test]
    fn a_book_that_agrees_with_the_resting_price_restarts_the_pull_clock() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");
        q.set_risk(Some(Always::new(false)));

        // mispriced and refused: the clock starts here
        intents.clear();
        pm_bid(&mut bb, "0.34", 2, 130_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_none(), "{intents:?}");

        // INSIDE the delay the book returns to the price we rest. The cap is
        // still refusing, and this quote is still the right one.
        intents.clear();
        pm_bid(&mut bb, "0.30", 3, 155_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 155.0, &mut oid, &mut intents);
        assert!(intents.is_empty(), "a correctly-priced quote is not even asked about: {intents:?}");

        // it drifts away again PAST the original deadline — but this run of
        // being mispriced is one event old, so the quote stays.
        intents.clear();
        pm_bid(&mut bb, "0.34", 4, 165_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 165.0, &mut oid, &mut intents);
        assert!(
            cancel_on(&intents, "P").is_none(),
            "the clock must restart from the new mispricing: {intents:?}"
        );

        // ...and a full delay from THAT point, it goes.
        intents.clear();
        pm_bid(&mut bb, "0.34", 5, 196_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 165.0 + CAP_REFUSAL_PULL_S, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "{intents:?}");
    }

    /// **THE ANTI-CHURN BOUND: one cancel per resting quote, not one per event.**
    ///
    /// Pulling on every book event of a jam is its own failure — the venue sees
    /// churn and the maker loses queue position permanently. The bound is
    /// structural rather than a second timer: the pull empties `resting`, and
    /// only a PLACE refills it, which needs the gate to allow (clearing the
    /// clock) and to clear `min_requote_s`. So the ceiling under a cap that
    /// never lifts is exactly one cancel per (leg, side) for the whole jam,
    /// however many events it spans.
    ///
    /// The skips keep coming for all of them: a persistent refusal that produced
    /// no record is how eleven hours of this went unnoticed.
    #[test]
    fn a_cap_that_never_lifts_pulls_a_side_once_and_not_once_per_event() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");
        q.set_risk(Some(Always::new(false)));

        // 500 book events over 5000s of jam, all wanting the same wrong price
        intents.clear();
        let n = 500;
        for k in 0..n {
            let now = 130.0 + 10.0 * k as f64;
            pm_bid(&mut bb, "0.34", 2 + k as u64, (now * 1e9) as i64);
            q.on_book(&mut cx, &fees, &bb, now, &mut oid, &mut intents);
        }
        let cancels = intents.iter().filter(|i| matches!(i, Intent::Cancel(_))).count();
        assert_eq!(cancels, 1, "the jam must cost ONE cancel, not {cancels}");
        assert!(!any_place(&intents), "and place nothing under the cap: {intents:?}");
        assert_eq!(skips(&intents).len(), n, "every refusal must still be recorded");
    }

    /// An UNVIABLE quote is still cancelled promptly when risk refuses — the
    /// gate must never strand an order the book says is bad.
    #[test]
    fn risk_never_blocks_a_cancel() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");

        q.set_risk(Some(Always::new(false)));
        intents.clear();
        // K collapses => the PM quote is unviable
        bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.30", "500")],
                          vec![lvl("0.99", "1")], 2, 131_000_000_000, None);
        q.on_book(&mut cx, &fees, &bb, 131.0, &mut oid, &mut intents);

        assert!(
            cancel_on(&intents, "P").is_some(),
            "an unviable quote must still cancel: {intents:?}"
        );
    }

    // ---- the two release paths the QUOTER owns ----
    //
    // A quote reserves capital when it is allowed and rests. Everything below
    // is about giving it back: a reservation that leaks is a cap that ratchets
    // shut and silently stops all trading, which is worse than the overshoot it
    // exists to bound.

    /// A gate with a TOPIC BUDGET: it refuses anything larger than `room` and
    /// reports `room` as the headroom, which is the shape `config/topics.yaml`
    /// produces once a topic has been partly filled.
    struct Budgeted {
        room: i64,
        placed: std::sync::Mutex<Vec<i64>>,
    }

    impl Budgeted {
        fn new(room: i64) -> std::sync::Arc<Budgeted> {
            std::sync::Arc::new(Budgeted { room, placed: std::sync::Mutex::new(Vec::new()) })
        }
        /// The notionals the gate ALLOWED, in order — so a test can prove the
        /// reservation was taken once, at the resized clip and not the original.
        fn allowed(&self) -> Vec<i64> {
            self.placed.lock().expect("placed").clone()
        }
    }

    impl RiskGate for Budgeted {
        fn admits(
            &self,
            _rel: &Rel,
            _venue: Venue,
            notional: i64,
            _rests_on: (&str, BookSide),
        ) -> bool {
            notional <= self.room
        }

        fn check(
            &self,
            _rel: &Rel,
            _venue: Venue,
            notional: i64,
            _rests_on: Option<(&str, BookSide)>,
        ) -> RiskVerdict {
            if notional <= self.room {
                self.placed.lock().expect("placed").push(notional);
                RiskVerdict { allowed: true, reasons: vec![], topic_headroom: Some(self.room) }
            } else {
                RiskVerdict {
                    allowed: false,
                    reasons: vec![format!("topic budget [t]: 189+{notional} > 196")],
                    topic_headroom: Some(self.room),
                }
            }
        }

        fn release(&self, _rel_id: &str, _market_id: &str, _side: BookSide) {}
    }

    /// A TOPIC WITH ROOM FOR LESS THAN A CLIP IS A THROTTLE, NOT A CLIFF.
    ///
    /// `config/topics.yaml` states the invariant in its own header — "EVERY
    /// BUDGET CLEARS `deployed + 2 * clip`... a headroom smaller than one clip
    /// does not slow a topic down, it FREEZES it" — and then asks a human to
    /// maintain it. That is not maintainable: the 2026-08-19 re-size satisfied
    /// it, the fills of 08-20..23 spent the slack, and by 08-24 `nobel-peace-26`
    /// sat at 189/196 refusing a clip of 25 against 7 contracts of room it would
    /// gladly have taken — 3,564 times in 27 h.
    ///
    /// The hedge here is 500 deep, so the clip wants its ceiling; the topic has 7.
    #[test]
    fn a_topic_with_room_for_less_than_a_clip_quotes_what_fits() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let gate = Budgeted::new(7);
        q.set_risk(Some(gate.clone()));
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);

        let p = place_on(&intents, "P").expect("the topic has room for 7, so 7 rests");
        assert_eq!(p.count, 7, "sized to the budget, not to the hedge");
        assert_eq!(gate.allowed(), vec![7], "reserved once, at the size it rested");
    }

    /// ...BUT NOT BELOW `MIN_CLIP`. A topic with room for one contract is a
    /// topic that is full for practical purposes, and quoting a dust clip pays
    /// the same two round trips for a fraction of the edge.
    #[test]
    fn a_topic_with_less_room_than_min_clip_still_refuses() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let gate = Budgeted::new(MIN_CLIP - 1);
        q.set_risk(Some(gate.clone()));
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);

        assert!(!any_place(&intents), "{intents:?}");
        assert!(gate.allowed().is_empty(), "and nothing was reserved");
    }

    /// RELEASE ON CANCEL. The book stops funding the quote, the quoter pulls
    /// it, and the capital it was holding goes back — reserved and released
    /// name the same slot.
    #[test]
    fn a_cancelled_quote_releases_the_slot_it_reserved() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let gate = Always::new(true);
        q.set_risk(Some(gate.clone()));
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(gate.log(), vec!["+P/bid"], "the resting quote reserves its slot");

        // K collapses => the PM quote is unviable => prompt cancel
        intents.clear();
        bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.30", "500")],
                          vec![lvl("0.99", "1")], 2, 131_000_000_000, None);
        q.on_book(&mut cx, &fees, &bb, 131.0, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "{intents:?}");
        assert_eq!(gate.log(), vec!["+P/bid", "-P/bid"], "and gives it back");
    }

    /// RELEASE ON THE HALT PATHS. `cancel_all` has exactly two production
    /// callers — the kill switch and the feed-stale pull — and both pull quotes
    /// the engine will not re-place until the condition clears. Holding their
    /// capital would leave a killed engine unable to quote once the kill was
    /// lifted. (The shutdown sweep is NOT one of them: it is venue-level and
    /// touches no quoter.)
    #[test]
    fn cancel_all_releases_every_slot_it_pulls() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let gate = Always::new(true);
        q.set_risk(Some(gate.clone()));
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(gate.log(), vec!["+P/bid"]);

        intents.clear();
        q.cancel_all(&mut cx, 200.0, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "{intents:?}");
        assert_eq!(gate.log(), vec!["+P/bid", "-P/bid"]);
    }

    /// RELEASE ON REPRICE, and the one release path that is really a rewrite:
    /// an amend names the SAME slot, so the gate replaces that quote's
    /// reservation instead of stacking a second one.
    ///
    /// This is also what makes a place the VENUE REJECTED self-heal. The engine
    /// is never told about a rejection (`exec.rs` counts `exec_failed` and emits
    /// nothing), so the quoter goes on believing it rests — and the reservation
    /// lasts exactly as long as that belief, until the next book event on the
    /// market reprices the slot or cancels it.
    #[test]
    fn a_reprice_names_the_slot_it_already_reserved() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let gate = Always::new(true);
        q.set_risk(Some(gate.clone()));
        let mut oid = 0;
        let mut intents = Vec::new();

        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some(), "{intents:?}");

        // past min_requote_s, with a book that wants a different price
        intents.clear();
        pm_bid(&mut bb, "0.34", 2, 130_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        let reprice = place_on(&intents, "P").expect("the reprice");
        assert!(reprice.replaces.is_some(), "{intents:?}");
        assert_eq!(
            gate.log(),
            vec!["+P/bid", "+P/bid"],
            "the same slot twice — never a cancel of the old and a second holding"
        );
    }

    /// RELEASE ON THE STALE-CAP PULL, and this is the release that matters
    /// most.
    ///
    /// `CAP_REFUSAL_PULL_S` (#35) pulls a quote whose price the quoter has
    /// rejected while the caps refuse the replacement — so the quote is coming
    /// off precisely BECAUSE capital is scarce, and its reservation is the
    /// headroom the next quote needs. Leaking it there would be the worst
    /// possible place to leak: the cap ratchets shut exactly when it is already
    /// jammed, and nothing short of a kill or a feed-stale pull reopens it.
    ///
    /// This path did not exist when the reservation was written; it arrived on
    /// main in #35 and is reachable only by reserving first and refusing after.
    #[test]
    fn a_quote_pulled_for_a_stale_cap_refusal_gives_its_capital_back() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let gate = Always::new(true);
        q.set_risk(Some(gate.clone()));
        let mut oid = 0;
        let mut intents = Vec::new();

        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(gate.log(), vec!["+P/bid"], "the quote rests holding its clip");

        // the caps fill up under the resting quote, and the book moves enough
        // to want a reprice the gate will not allow
        gate.set(false);
        intents.clear();
        pm_bid(&mut bb, "0.34", 2, 130_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_none(), "the FIRST refusal holds it: {intents:?}");
        assert_eq!(gate.log(), vec!["+P/bid"], "and releases nothing");

        // ...past CAP_REFUSAL_PULL_S the stale quote comes off
        intents.clear();
        pm_bid(&mut bb, "0.34", 3, 200_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 200.0, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "expected the pull: {intents:?}");
        assert_eq!(
            gate.log(),
            vec!["+P/bid", "-P/bid"],
            "a quote pulled BECAUSE capital is scarce must hand its capital back"
        );
    }

    /// A REFUSED quote reserves nothing, so a cap that is already full does not
    /// fill itself further every time it says no.
    #[test]
    fn a_refused_quote_reserves_nothing() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let gate = Always::new(false);
        q.set_risk(Some(gate.clone()));
        let mut oid = 0;
        let mut intents = Vec::new();
        pm_bid(&mut bb, "0.30", 1, 2_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(gate.log().is_empty(), "{:?}", gate.log());
    }
}

/// audit C5 — the maker path had no crossed-book guard, and crossed Kalshi
/// books are chronic: 6 of 191 markets on the 2026-07-28 tape, 4 of them still
/// crossed at end-of-tape, worst run 441 min. On the other venue there were
/// NONE — 0 of 749 PM-US markets over 7.76M events, because that feed is
/// snapshot-only and so has no add-and-never-remove failure mode.
///
/// Every fixture here is the real KXRATECUT-26DEC31 / usfed-2026-cut pair,
/// which was in `config/tradable.yaml` and matched by the armed drop-in's
/// `--rel-prefix xvus-fedcut-26`, so this was live exposure and not a
/// hypothetical. The control fixture differs from the crossed one in ONE value
/// — the Kalshi bid — so any test that passes for the wrong reason shows up as
/// the control failing.
#[cfg(test)]
mod crossed_book_tests {
    use super::tests_support::{any_cancel, any_place, lvl, skips};
    use super::*;
    use crate::model::Level;
    use crate::scan::RelLeg;

    const KMKT: &str = "KXRATECUT-26DEC31";
    const PMKT: &str = "cbpac-usfed-2026-cut";

    /// Kalshi bid/ask as given; PM-US bid 0.1600 / ask 0.1700 (the tape's true
    /// PM-US book, which agreed with Kalshi's real 0.1820 ask).
    fn books(k_bids: Vec<Level>, k_asks: Vec<Level>) -> (Cx, FeeSchedule, BookBuilder, Quoter) {
        let mut cx = Cx::default();
        let fees = FeeSchedule::new(&mut cx);
        let mut bb = BookBuilder::new();
        bb.apply_snapshot(Venue::Kalshi, KMKT, k_bids, k_asks, 1, 1_000_000_000, None);
        bb.apply_snapshot(Venue::PolymarketUs, PMKT, vec![lvl("0.1600", "330")],
                          vec![lvl("0.1700", "330")], 1, 1_000_000_000, None);
        let rel = Rel {
            id: "xvus-fedcut-26-usfed-2026-cut".into(),
            rtype: RelType::CrossVenueEquivalent,
            tranche: "head".into(),
            legs: vec![
                RelLeg { venue: Venue::Kalshi, market_id: KMKT.into() },
                RelLeg { venue: Venue::PolymarketUs, market_id: PMKT.into() },
            ],
        };
        (cx, fees, bb, Quoter::new(rel))
    }

    /// The phantom ask, exactly as recorded: added twice, never removed, and
    /// pinned as best-ask under the bid because asks sort ascending.
    fn phantom_asks() -> Vec<Level> {
        vec![lvl("0.0730", "26")]
    }

    fn run(q: &mut Quoter, cx: &mut Cx, fees: &FeeSchedule, bb: &BookBuilder) -> Vec<Intent> {
        let mut oid = 0u64;
        let mut intents = Vec::new();
        q.on_book(cx, fees, bb, 1.0, &mut oid, &mut intents);
        intents
    }

    /// THE failure this fix exists to stop: `maker_ask_quote` walks the hedge
    /// ask ladder, whose first level on a crossed book is the phantom. The
    /// quote looks profitable, rests, gets lifted — and the hedge then refuses
    /// at `max_slip 0.01` because 0.073 was never there. Naked short to
    /// resolution.
    #[test]
    fn a_crossed_hedge_book_produces_no_maker_quote() {
        let (mut cx, fees, bb, mut q) = books(vec![lvl("0.1770", "305")], phantom_asks());
        let intents = run(&mut q, &mut cx, &fees, &bb);
        assert!(
            !any_place(&intents),
            "quoted off a crossed book: {intents:?}"
        );
    }

    /// The over-correction guard. Same ask, same sizes, same PM-US book — the
    /// Kalshi BID moves one tick below the ask instead of ten cents above it.
    /// A quote must still come out, or the fix has switched the maker off.
    #[test]
    fn an_uncrossed_book_of_the_same_shape_still_quotes() {
        let (mut cx, fees, bb, mut q) = books(vec![lvl("0.0720", "305")], phantom_asks());
        let intents = run(&mut q, &mut cx, &fees, &bb);
        assert!(
            any_place(&intents),
            "the guard silenced a sane book: {intents:?}"
        );
        assert!(
            !skips(&intents).iter().any(|s| s.contains("crossed book")),
            "a sane book must raise no crossed-book skip: {intents:?}"
        );
    }

    /// A locked book (bid == ask) is refused, per `Book::crossing`: both venues
    /// match on equality, so locked means our copy is stale — and there is no
    /// room to post inside it anyway. One tick apart is NOT locked and trades.
    #[test]
    fn a_locked_book_is_refused_but_a_one_tick_book_is_not() {
        let (mut cx, fees, bb, mut q) = books(vec![lvl("0.0730", "305")], phantom_asks());
        let locked = run(&mut q, &mut cx, &fees, &bb);
        assert!(
            !any_place(&locked),
            "quoted off a locked book: {locked:?}"
        );
        assert!(
            skips(&locked).iter().any(|s| s.contains("bid 0.0730 >= ask 0.0730")),
            "a locked book must say it is locked: {locked:?}"
        );

        let (mut cx, fees, bb, mut q) = books(vec![lvl("0.0720", "305")], phantom_asks());
        let tight = run(&mut q, &mut cx, &fees, &bb);
        assert!(
            any_place(&tight),
            "a one-tick spread is a normal book: {tight:?}"
        );
    }

    /// Attribution (audit C5 item 4): "the venue's book is crossed" must not
    /// look like "there is no edge". A crossed book emits a skip naming the
    /// venue, the market and the inversion; a merely unprofitable book is
    /// silent, which is what the operator sees today for a no-edge market.
    #[test]
    fn the_crossed_skip_is_distinguishable_from_a_no_edge_skip() {
        let (mut cx, fees, bb, mut q) = books(vec![lvl("0.1770", "305")], phantom_asks());
        let crossed = run(&mut q, &mut cx, &fees, &bb);
        let reasons = skips(&crossed);
        assert!(!reasons.is_empty(), "six hours of corruption must log something: {crossed:?}");
        for r in &reasons {
            assert_eq!(
                r,
                &format!("crossed book kalshi {KMKT} bid 0.1770 >= ask 0.0730"),
                "the skip must name venue, market and both prices"
            );
        }

        // No-edge control: a sane Kalshi book that funds nothing (hedging NO
        // costs 1 - 0.0100 = 0.99, so no maker bid clears fees) and offers
        // nothing worth an ask. Silence, and crucially no crossed-book reason.
        let (mut cx, fees, bb, mut q) =
            books(vec![lvl("0.0100", "305")], vec![lvl("0.9900", "305")]);
        let no_edge = run(&mut q, &mut cx, &fees, &bb);
        assert!(
            !skips(&no_edge).iter().any(|s| s.contains("crossed book")),
            "a no-edge book must not be reported as crossed: {no_edge:?}"
        );
    }

    /// Fail closed on a book that goes bad UNDER a resting quote: we can no
    /// longer verify the hedge, so the quote comes off. The crossed check sits
    /// ahead of pricing precisely so it falls into the existing cancel path.
    #[test]
    fn a_book_that_crosses_under_a_resting_quote_pulls_it() {
        let (mut cx, fees, mut bb, mut q) = books(vec![lvl("0.0720", "305")], phantom_asks());
        let placed = run(&mut q, &mut cx, &fees, &bb);
        assert!(any_place(&placed), "{placed:?}");

        // the 2026-07-28 corruption arrives: a bid above the standing ask
        bb.apply_snapshot(Venue::Kalshi, KMKT, vec![lvl("0.1770", "305")], phantom_asks(),
                          2, 2_000_000_000, None);
        let mut oid = 99u64;
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 2.0, &mut oid, &mut intents);
        assert!(
            any_cancel(&intents),
            "a quote resting on a corrupt book must be pulled: {intents:?}"
        );
        assert!(
            !any_place(&intents),
            "and nothing may be re-posted: {intents:?}"
        );
    }

    /// `hedge_anchor` (bins/arb-trader/src/engine.rs) is the OTHER blind
    /// `asks.first()` read in C5. It lives outside this crate, so what is
    /// pinned here is the primitive its fix uses and the reason the fix works:
    /// on the crossed book `asks.first()` IS the phantom, and filtering on
    /// `is_crossed()` is what stops the anchor from being minted at 0.073 —
    /// a price the hedge could then never reach inside `max_slip 0.01`.
    ///
    /// The engine-side one-liner (owned by the engine batch, see the B4a
    /// report) is:
    ///   let book = books.get(hedge.venue, &hedge.market_id).filter(|b| !b.is_crossed())?;
    #[test]
    fn the_anchor_primitive_refuses_a_phantom_asks_first() {
        let (_cx, _fees, bb, _q) = books(vec![lvl("0.1770", "305")], phantom_asks());
        let book = bb.get(Venue::Kalshi, KMKT).expect("book");

        // what engine.rs does today
        assert_eq!(book.asks.first().map(|l| l.price.as_str()), Some("0.0730"),
                   "the phantom is best-ask, as asks sort ascending");
        // what the one-liner does
        assert!(Some(book).filter(|b| !b.is_crossed()).is_none(),
                "the filter must refuse the crossed book");

        // and on the true book (bid 0.1760 / ask 0.1820) it anchors normally
        let (_cx, _fees, bb, _q) =
            books(vec![lvl("0.1760", "305")], vec![lvl("0.1820", "305")]);
        let book = bb.get(Venue::Kalshi, KMKT).expect("book");
        assert_eq!(
            Some(book)
                .filter(|b| !b.is_crossed())
                .and_then(|b| b.asks.first())
                .map(|l| l.price.as_str()),
            Some("0.1820")
        );
    }


    /// The order `cancel_all` emits is ASK before BID, because it has always
    /// sorted by the wire spelling and `"ask" < "bid"`.
    ///
    /// This is here because nothing else can catch it. `cancel_all` runs on the
    /// kill switch and the feed-stale pull, and the bench replay that produces
    /// the golden digest fires neither — so a reversal is invisible to the one
    /// gate the campaign trusts. It was invisible to all 402 tests too: adding
    /// `#[derive(Ord)]` to `BookSide` and letting `keys.sort()` use it reverses
    /// this order (declaration order puts `Bid` first) with the whole suite
    /// green. The missing derive and the comment above `sort_by` are the guard;
    /// this is what makes the guard fail loudly instead of silently.
    #[test]
    fn cancel_all_emits_the_ask_before_the_bid() {
        let (mut cx, _fees, _bb, mut q) = tests_support::fixture();
        let px = cx.parse_exact("0.42");
        for side in [BookSide::Bid, BookSide::Ask] {
            q.resting.insert(
                (0, side),
                RestingQuote {
                    order_id: format!("m-{}", side.as_str()),
                    price: px,
                    count: 1,
                    first_at_price: true,
                },
            );
        }
        let mut intents = Vec::new();
        q.cancel_all(&mut cx, 1.0, &mut intents);
        let sides: Vec<&str> = intents
            .iter()
            .filter_map(|i| match i {
                Intent::Cancel(c) => Some(c.side.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(sides, vec!["ask", "bid"], "cancel_all must emit ask before bid");
    }
}

/// Sizing the clip to what the HEDGE leg can absorb, rather than resting a
/// flat 5 behind a binary depth gate. See [`MIN_CLIP`]/[`MAX_CLIP`].
#[cfg(test)]
mod clip_sizing_tests {
    use super::tests_support::*;
    use super::*;

    /// `fixture()` quotes the PM leg (index 1), whose hedge is Kalshi. Quoting
    /// the PM BID means selling into the Kalshi BID if it fills, so that is
    /// the touch the clip is sized from — `size` is the only thing varied.
    fn k_bid(bb: &mut BookBuilder, size: &str) {
        k_bid_at(bb, "0.60", size);
    }

    fn k_bid_at(bb: &mut BookBuilder, px: &str, size: &str) {
        bb.apply_snapshot(
            Venue::Kalshi, "K", vec![lvl(px, size)],
            vec![lvl("0.99", "1")], 9, 9_000_000_000, None,
        );
    }

    /// What [`CLIP_RISK_USD`] buys of a leg that costs 0.60 a contract, the
    /// dearer leg against `k_bid`'s hedge: 83 of them are $49.80 and one more
    /// would be $50.40.
    const AT_60C: i64 = 83;

    /// The clip that gets placed on P against a Kalshi bid of `size`.
    fn placed_count(size: &str) -> Option<i64> {
        let (mut cx, fees, mut bb, mut q) = fixture();
        k_bid(&mut bb, size);
        pm_bid(&mut bb, "0.24", 2, 2_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        place_on(&intents, "P").map(|p| p.count)
    }

    /// THE CHANGE. A deep hedge used to rest 5 and now rests the ceiling; a
    /// shallow one rests exactly what the touch holds instead of being refused
    /// or oversized. Measured on the live book, the Kalshi touch has a median
    /// of 21 contracts, so the flat 5 was leaving most of it unused.
    #[test]
    fn the_clip_is_sized_to_the_hedge_touch() {
        assert_eq!(placed_count("500"), Some(AT_60C), "a deep hedge takes the ceiling");
        assert_eq!(placed_count("25"), Some(25), "sized to the touch");
        assert_eq!(placed_count("12"), Some(12), "sized to the touch, not to 5");
        assert_eq!(placed_count("7"), Some(7));
        assert_eq!(placed_count("3"), Some(MIN_CLIP), "the floor still quotes");
    }

    /// [`MIN_CLIP`] is what replaced the old binary gate, and it must still
    /// refuse: below it a fill cannot be hedged at the touch at all.
    #[test]
    fn a_hedge_thinner_than_min_clip_quotes_nothing() {
        assert_eq!(placed_count("2"), None);
        assert_eq!(placed_count("1"), None);
        assert_eq!(placed_count("0"), None);
    }

    /// A resting clip the hedge can no longer cover is a LEGGING exposure, not
    /// merely a stale size, so it comes off promptly rather than waiting out
    /// `min_requote_s` — the same answer the old gate gave when the touch fell
    /// under the flat clip. `now` is only 1s past the entry, so the requote
    /// throttle is still in force and cannot be what produced the cancel.
    #[test]
    fn a_resting_quote_the_hedge_can_no_longer_cover_is_cancelled_promptly() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        k_bid(&mut bb, "500");
        pm_bid(&mut bb, "0.24", 2, 2_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(AT_60C));

        // The hedge touch collapses to 8 while we rest 83.
        k_bid(&mut bb, "8");
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(
            cancel_on(&intents, "P").is_some(),
            "83 resting against a hedge that can absorb 8 must come off: {intents:?}"
        );
    }

    /// The other direction is NOT urgent and must not churn: a hedge that gets
    /// DEEPER leaves the resting quote alone until something else moves it.
    /// Growing through a cancel/replace would trade a filled 25 for a queue
    /// position at the back.
    #[test]
    fn a_deeper_hedge_does_not_disturb_a_resting_quote() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        k_bid(&mut bb, "10");
        pm_bid(&mut bb, "0.24", 2, 2_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(10));

        k_bid(&mut bb, "500");
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(
            place_on(&intents, "P").is_none() && cancel_on(&intents, "P").is_none(),
            "a deeper hedge is not a reason to requote: {intents:?}"
        );
    }

    /// The clip placed on P's bid against a 500-deep Kalshi bid at `hedge`,
    /// with the PM bid we quote inside at `pm`.
    fn deep_bid_count(hedge: &str, pm: &str) -> Option<i64> {
        let (mut cx, fees, mut bb, mut q) = fixture();
        k_bid_at(&mut bb, hedge, "500");
        pm_bid(&mut bb, pm, 2, 2_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        place_on(&intents, "P").map(|p| p.count)
    }

    /// THE CEILING IS DOLLARS ON ONE LEG, NOT CONTRACTS. Either leg of a clip
    /// can be left alone and lose what it cost, and the hedge price says what
    /// the dearer one costs: itself, or one minus itself. So an even-money
    /// pair rests [`MAX_CLIP`], and a pair priced near either end rests little
    /// more than the 50 the contract ceiling used to give everything.
    #[test]
    fn a_deep_hedge_rests_what_the_risk_budget_buys_of_the_dearer_leg() {
        assert_eq!(deep_bid_count("0.50", "0.24"), Some(MAX_CLIP));
        assert_eq!(deep_bid_count("0.60", "0.24"), Some(AT_60C));
        assert_eq!(deep_bid_count("0.40", "0.24"), Some(AT_60C), "the hedge leg costs 0.60");
        assert_eq!(deep_bid_count("0.97", "0.24"), Some(51));
        assert_eq!(deep_bid_count("0.10", "0.03"), Some(55), "the hedge leg costs 0.90");
    }

    /// The same on the ASK, whose hedge is the Kalshi ask it would buy.
    #[test]
    fn an_ask_is_sized_by_the_dearer_leg_too() {
        let ask_count = |hedge: &str| {
            let (mut cx, fees, mut bb, mut q) = fixture();
            bb.apply_snapshot(
                Venue::Kalshi, "K", vec![lvl("0.01", "1")],
                vec![lvl(hedge, "500")], 9, 9_000_000_000, None,
            );
            bb.apply_snapshot(
                Venue::PolymarketUs, "P", vec![lvl("0.01", "1")],
                vec![lvl("0.90", "500")], 2, 2_000_000_000, None,
            );
            let (mut oid, mut intents) = (0u64, Vec::new());
            q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
            let p = place_on(&intents, "P").expect("the ask is quoted");
            assert_eq!(p.side, BookSide::Ask);
            p.count
        };
        assert_eq!(ask_count("0.50"), MAX_CLIP);
        assert_eq!(ask_count("0.40"), AT_60C);
        assert_eq!(ask_count("0.10"), 55, "55 x 0.90 is $49.50");
    }

    /// A resting quote's own leg was inside the ceiling when it was sized. A
    /// hedge price that moves so a NEW quote would be smaller, while the leg
    /// this one would take there got cheaper, is not a legging exposure, and
    /// pulling it would trade the queue position for nothing.
    #[test]
    fn a_hedge_leg_getting_cheaper_does_not_pull_a_resting_quote() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        k_bid_at(&mut bb, "0.50", "500");
        pm_bid(&mut bb, "0.24", 2, 2_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(MAX_CLIP));

        // Selling at 0.60 is NO at 0.40: a new quote would be sized to 83 by
        // its own leg, and the 100 resting below 0.50 stays.
        k_bid_at(&mut bb, "0.60", "500");
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(
            place_on(&intents, "P").is_none() && cancel_on(&intents, "P").is_none(),
            "{intents:?}"
        );
    }

    /// ...and one that makes the hedge leg DEARER than the ceiling is: selling
    /// 100 at 0.45 is NO at 0.55, $55 on a leg a second hedge would leave
    /// naked. It comes off as promptly as a hedge too thin to cover it.
    #[test]
    fn a_hedge_leg_costing_more_than_the_ceiling_pulls_a_resting_quote() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        k_bid_at(&mut bb, "0.50", "500");
        pm_bid(&mut bb, "0.24", 2, 2_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(MAX_CLIP));

        k_bid_at(&mut bb, "0.45", "500");
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "{intents:?}");
    }

    /// A quote sized exactly to the ceiling is AT it, not over it: the book
    /// it was sized on, seen again, leaves the 100 at 0.50 resting.
    #[test]
    fn a_quote_sized_to_the_ceiling_is_not_pulled_by_the_book_it_was_sized_on() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        k_bid_at(&mut bb, "0.50", "500");
        pm_bid(&mut bb, "0.24", 2, 2_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(MAX_CLIP));

        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(
            place_on(&intents, "P").is_none() && cancel_on(&intents, "P").is_none(),
            "{intents:?}"
        );
    }

    /// The ASK's hedge BUYS at the Kalshi ask, so that price is what its leg
    /// costs: 100 resting are left alone when it falls to 0.40, and pulled
    /// when it rises to 0.55 and the leg would cost $55.
    #[test]
    fn a_resting_ask_is_pulled_by_what_its_hedge_leg_would_cost() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let k_ask = |bb: &mut BookBuilder, px: &str| {
            bb.apply_snapshot(
                Venue::Kalshi, "K", vec![lvl("0.01", "1")],
                vec![lvl(px, "500")], 9, 9_000_000_000, None,
            )
        };
        k_ask(&mut bb, "0.50");
        bb.apply_snapshot(
            Venue::PolymarketUs, "P", vec![lvl("0.01", "1")],
            vec![lvl("0.90", "500")], 2, 2_000_000_000, None,
        );
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(
            place_on(&intents, "P").map(|p| (p.side, p.count)),
            Some((BookSide::Ask, MAX_CLIP))
        );

        k_ask(&mut bb, "0.40");
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(
            place_on(&intents, "P").is_none() && cancel_on(&intents, "P").is_none(),
            "{intents:?}"
        );

        k_ask(&mut bb, "0.55");
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 102.0, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "{intents:?}");
    }
}

/// Who is ahead of us at our own price, both sides. The books are the two
/// shapes `touch_excl_self` documents: the KXNOBELPEACE-26-SUD:bid join-behind
/// cycle, and the `cpc-btc-*-140k:ask` wall that makes the skip conditional.
#[cfg(test)]
mod queue_priority_tests {
    use super::tests_support::{cancel_on, fixture, lvl, place_on};
    use super::*;
    use crate::model::Level;
    use crate::scan::RelLeg;

    /// The PM-US book with `bids` as given. The 1-lot ask is the `fixture()`
    /// shape and it is load-bearing: one lot is under `MIN_CLIP`, so
    /// `hedge_clip` refuses the P ask and
    /// the K ask against it, and K's own bid never beats its 0.60 touch, so the
    /// P BID is the only side that can emit anything. An unexpected intent in
    /// these tests is therefore the defect, not the fixture.
    fn pm(bb: &mut BookBuilder, bids: Vec<Level>, seq: u64, ts_ns: i64) {
        bb.apply_snapshot(
            Venue::PolymarketUs, "P", bids, vec![lvl("0.99", "1")], seq, ts_ns, None,
        );
    }

    /// Zero order traffic on the maker leg — the thing the flip cycle spent
    /// 2,836 places on.
    fn quiet(intents: &[Intent]) -> bool {
        place_on(intents, "P").is_none() && cancel_on(intents, "P").is_none()
    }

    fn bid_target(q: &Quoter, cx: &mut Cx, fees: &FeeSchedule, bb: &BookBuilder) -> String {
        let t = q.target(cx, fees, bb, 1, BookSide::Bid, 5, q.apr_margin).expect("a bid target");
        Quoter::px(cx, t)
    }

    /// Entry against a 0.24 touch: one tick inside, 5 lots, ours alone at 0.25.
    fn resting_at_25() -> (Cx, FeeSchedule, BookBuilder, Quoter, u64) {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0u64;
        let mut intents = Vec::new();
        pm(&mut bb, vec![lvl("0.24", "3")], 1, 1_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(
            place_on(&intents, "P").map(|p| p.price.as_str()),
            Some("0.25"),
            "the entry itself moved: {intents:?}"
        );
        (cx, fees, bb, q, oid)
    }

    /// A counterparty adds 5 lots at the price we already rest at. They are
    /// BEHIND us in the FIFO — our place preceded theirs — so the level is
    /// still ours to be filled on first, and stepping a tick over it buys
    /// nothing but a new order at the back of a worse queue.
    ///
    /// `now` is 30s past the entry, so the requote throttle is NOT what holds
    /// this quote: a test that leaned on `min_requote_s` would pass with the
    /// defect intact.
    #[test]
    fn a_joiner_behind_us_at_our_level_is_not_competition() {
        let (mut cx, fees, mut bb, mut q, mut oid) = resting_at_25();
        let mut intents = Vec::new();
        pm(&mut bb, vec![lvl("0.25", "10"), lvl("0.24", "3")], 2, 130_000_000_000);
        assert_eq!(bid_target(&q, &mut cx, &fees, &bb), "0.25", "stepped off our own level");
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "requoted over a joiner behind us: {intents:?}");
    }

    /// The other half of the cycle, and the half that makes it a CYCLE: the
    /// joiner pulls, the level goes back to our 5 lots alone, and the old rule
    /// stepped straight back down to the price it had just left.
    #[test]
    fn the_joiner_leaving_causes_no_retreat_either() {
        let (mut cx, fees, mut bb, mut q, mut oid) = resting_at_25();
        let mut intents = Vec::new();
        pm(&mut bb, vec![lvl("0.25", "10"), lvl("0.24", "3")], 2, 130_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "requoted on the join: {intents:?}");

        intents.clear();
        pm(&mut bb, vec![lvl("0.25", "5"), lvl("0.24", "3")], 3, 160_000_000_000);
        assert_eq!(bid_target(&q, &mut cx, &fees, &bb), "0.25", "retreated when they left");
        q.on_book(&mut cx, &fees, &bb, 160.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "requoted on the pull: {intents:?}");
    }

    /// The untouched path. Nothing of ours rests, so 0.25 is somebody else's
    /// level with somebody else's priority, and the only way to be filled ahead
    /// of them is to outbid them. This is the rule the fix must not weaken into
    /// a hysteresis band.
    #[test]
    fn a_foreign_level_is_still_stepped_over_when_we_are_not_on_it() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0u64;
        let mut intents = Vec::new();
        pm(&mut bb, vec![lvl("0.25", "5"), lvl("0.24", "3")], 1, 1_000_000_000);
        assert_eq!(
            bid_target(&q, &mut cx, &fees, &bb),
            "0.26",
            "failed to improve on a foreign touch"
        );
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.price.as_str()), Some("0.26"), "{intents:?}");
    }

    /// The skip is keyed on OUR price, not on "a level we were once at". We
    /// rest at 0.26; the 0.25 under it is foreign the moment we leave it, and
    /// it is still what the next quote has to beat.
    #[test]
    fn a_level_we_left_is_foreign_again() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let mut oid = 0u64;
        let mut intents = Vec::new();
        pm(&mut bb, vec![lvl("0.25", "5"), lvl("0.24", "3")], 1, 1_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.price.as_str()), Some("0.26"), "{intents:?}");

        intents.clear();
        pm(&mut bb, vec![lvl("0.26", "5"), lvl("0.25", "5"), lvl("0.24", "3")], 2, 130_000_000_000);
        let comp = q.touch_excl_self(&mut cx, &bb, 1, BookSide::Bid).expect("competition");
        assert_eq!(Quoter::px(&mut cx, comp), "0.25", "skipped a level we do not hold");
        assert_eq!(bid_target(&q, &mut cx, &fees, &bb), "0.26");
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "{intents:?}");
    }

    /// The ask side is a separate branch of `target`, so it gets its own pair.
    /// K is deep on BOTH sides here (the P ask is hedged by taking K's ask, so
    /// `hedge_clip` sizes from that touch), and the P bid is 1 lot — under
    /// `MIN_CLIP` — which
    /// keeps K's own bid quiet the way the 1-lot ask does above.
    fn ask_fixture(asks: Vec<Level>) -> (Cx, FeeSchedule, BookBuilder, Quoter) {
        let mut cx = Cx::default();
        let fees = FeeSchedule::new(&mut cx);
        let mut bb = BookBuilder::new();
        bb.apply_snapshot(
            Venue::Kalshi, "K", vec![lvl("0.20", "500")], vec![lvl("0.30", "500")],
            1, 1_000_000_000, None,
        );
        bb.apply_snapshot(
            Venue::PolymarketUs, "P", vec![lvl("0.50", "1")], asks, 1, 1_000_000_000, None,
        );
        let rel = Rel {
            id: "xv-test".into(),
            rtype: RelType::CrossVenueEquivalent,
            tranche: "head".into(),
            legs: vec![
                RelLeg { venue: Venue::Kalshi, market_id: "K".into() },
                RelLeg { venue: Venue::PolymarketUs, market_id: "P".into() },
            ],
        };
        (cx, fees, bb, Quoter::new(rel))
    }

    fn pm_asks(bb: &mut BookBuilder, asks: Vec<Level>, seq: u64, ts_ns: i64) {
        bb.apply_snapshot(
            Venue::PolymarketUs, "P", vec![lvl("0.50", "1")], asks, seq, ts_ns, None,
        );
    }

    fn ask_target(q: &Quoter, cx: &mut Cx, fees: &FeeSchedule, bb: &BookBuilder) -> String {
        let t = q.target(cx, fees, bb, 1, BookSide::Ask, 5, q.apr_margin).expect("an ask target");
        Quoter::px(cx, t)
    }

    /// Mirror of the bid case: we rest 5 at 0.75, a joiner adds 5 at 0.75, and
    /// the old rule undercut its own offer to 0.74.
    #[test]
    fn a_joiner_behind_our_ask_is_not_competition_either() {
        let (mut cx, fees, mut bb, mut q) = ask_fixture(vec![lvl("0.76", "3")]);
        let mut oid = 0u64;
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(
            place_on(&intents, "P").map(|p| p.price.as_str()),
            Some("0.75"),
            "the entry itself moved: {intents:?}"
        );

        intents.clear();
        pm_asks(&mut bb, vec![lvl("0.75", "10"), lvl("0.76", "3")], 2, 130_000_000_000);
        assert_eq!(ask_target(&q, &mut cx, &fees, &bb), "0.75", "undercut our own offer");
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "requoted over a joiner behind us: {intents:?}");
    }

    /// THE case that makes the skip conditional, lifted off the golden tape:
    /// `cpc-btc-hitprice-high-yr-12-31-2026-140k:ask`, 1,500,238 lots at 0.07
    /// and the next offer 83 ticks away at 0.90. Our 0.07 is the cheapest offer
    /// the hedge pays for, so we JOIN that wall rather than open a level — and
    /// every lot of it is ahead of ours.
    ///
    /// Skipping it on price equality alone reads the 0.90 as the competition,
    /// walks the quote out to 0.89, and brings it straight back once the wall
    /// is foreign again. That flip ran 218 places on this one market and 1,212
    /// across the tape against a baseline of 182.
    #[test]
    fn a_wall_we_joined_is_still_competition() {
        let mut cx = Cx::default();
        let fees = FeeSchedule::new(&mut cx);
        let mut bb = BookBuilder::new();
        // K's ask is the hedge, and it is what puts our cheapest offer at 0.07.
        bb.apply_snapshot(
            Venue::Kalshi, "K", vec![lvl("0.02", "500")], vec![lvl("0.06", "500")],
            1, 1_000_000_000, None,
        );
        let wall = vec![lvl("0.07", "1500238"), lvl("0.90", "25")];
        bb.apply_snapshot(
            Venue::PolymarketUs, "P", vec![lvl("0.05", "1")], wall.clone(), 1, 1_000_000_000, None,
        );
        let rel = Rel {
            id: "xv-test".into(),
            rtype: RelType::CrossVenueEquivalent,
            tranche: "head".into(),
            legs: vec![
                RelLeg { venue: Venue::Kalshi, market_id: "K".into() },
                RelLeg { venue: Venue::PolymarketUs, market_id: "P".into() },
            ],
        };
        let mut q = Quoter::new(rel);
        let mut oid = 0u64;
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(
            place_on(&intents, "P").map(|p| p.price.as_str()),
            Some("0.07"),
            "we should join the wall, not price through it: {intents:?}"
        );

        // Same book, 30s later. The wall is not ours to skip.
        intents.clear();
        bb.apply_snapshot(
            Venue::PolymarketUs, "P", vec![lvl("0.05", "1")], wall, 2, 130_000_000_000, None,
        );
        assert_eq!(ask_target(&q, &mut cx, &fees, &bb), "0.07", "jumped the gap to 0.89");
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "abandoned the touch: {intents:?}");
    }

    /// Mirror of the untouched path: no offer of ours rests, so 0.75 is a
    /// foreign one and we still undercut it.
    #[test]
    fn a_foreign_ask_is_still_undercut_when_we_are_not_on_it() {
        let (mut cx, fees, bb, mut q) = ask_fixture(vec![lvl("0.75", "5"), lvl("0.76", "3")]);
        let mut oid = 0u64;
        let mut intents = Vec::new();
        assert_eq!(
            ask_target(&q, &mut cx, &fees, &bb),
            "0.74",
            "failed to improve on a foreign offer"
        );
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.price.as_str()), Some("0.74"), "{intents:?}");
    }

    /// The size of the quote resting on the P leg's `side`.
    fn rests(q: &Quoter, side: BookSide) -> i64 {
        q.resting.get(&(1, side)).expect("a resting quote").count
    }

    /// We opened 0.25, a queue formed behind us there, and then the 0.24 bid
    /// under us left for 0.20. The old rule repriced to 0.21 — one tick over
    /// the new competition, and behind every lot queued at 0.25. The front of
    /// that queue is worth more than four ticks: whoever leads it is filled
    /// first.
    #[test]
    fn a_queue_behind_our_bid_holds_it_when_the_bid_under_it_leaves() {
        let (mut cx, fees, mut bb, mut q, mut oid) = resting_at_25();
        let queued = (rests(&q, BookSide::Bid) + 500).to_string();
        let mut intents = Vec::new();
        pm(&mut bb, vec![lvl("0.25", &queued), lvl("0.24", "3")], 2, 130_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "requoted on the join: {intents:?}");

        intents.clear();
        pm(&mut bb, vec![lvl("0.25", &queued), lvl("0.20", "3")], 3, 160_000_000_000);
        assert_eq!(bid_target(&q, &mut cx, &fees, &bb), "0.25", "retreated behind our own queue");
        q.on_book(&mut cx, &fees, &bb, 160.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "{intents:?}");
    }

    /// The ask mirror, in the shape of the erlhaa cycle: we opened 0.75, a
    /// queue formed behind us, the 0.76 offer beyond us left for 0.80, and the
    /// old rule walked our offer out to 0.79 behind that queue.
    #[test]
    fn a_queue_behind_our_ask_holds_it_when_the_offer_over_it_leaves() {
        let (mut cx, fees, mut bb, mut q) = ask_fixture(vec![lvl("0.76", "3")]);
        let mut oid = 0u64;
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.price.as_str()), Some("0.75"), "{intents:?}");
        let queued = (rests(&q, BookSide::Ask) + 500).to_string();

        intents.clear();
        pm_asks(&mut bb, vec![lvl("0.75", &queued), lvl("0.76", "3")], 2, 130_000_000_000);
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "requoted on the join: {intents:?}");

        intents.clear();
        pm_asks(&mut bb, vec![lvl("0.75", &queued), lvl("0.80", "3")], 3, 160_000_000_000);
        assert_eq!(ask_target(&q, &mut cx, &fees, &bb), "0.75", "retreated behind our own queue");
        q.on_book(&mut cx, &fees, &bb, 160.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "{intents:?}");
    }

    /// Alone at our level there is no queue to lose, so the quote still
    /// follows the competition away and pays less. A level holding exactly
    /// our own size is alone: equality is not a queue.
    #[test]
    fn alone_at_our_level_the_bid_still_follows_the_competition_down() {
        let (mut cx, fees, mut bb, mut q, mut oid) = resting_at_25();
        let ours = rests(&q, BookSide::Bid).to_string();
        let mut intents = Vec::new();
        pm(&mut bb, vec![lvl("0.25", &ours), lvl("0.20", "3")], 2, 130_000_000_000);
        assert_eq!(bid_target(&q, &mut cx, &fees, &bb), "0.21");
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        let p = place_on(&intents, "P").expect("a reprice");
        assert_eq!((p.price.as_str(), p.old_price.as_deref()), ("0.21", Some("0.25")), "{intents:?}");
    }

    /// The hold only refuses a RETREAT. Outbid while leading a queue, the
    /// quote still steps over the new bid.
    #[test]
    fn a_queue_behind_us_does_not_stop_us_answering_an_outbid() {
        let (mut cx, fees, mut bb, q, _) = resting_at_25();
        let queued = (rests(&q, BookSide::Bid) + 500).to_string();
        pm(&mut bb, vec![lvl("0.26", "5"), lvl("0.25", &queued)], 2, 130_000_000_000);
        assert_eq!(bid_target(&q, &mut cx, &fees, &bb), "0.27");
    }

    /// Nor does it hold a price the hedge no longer pays. Kalshi's bid falls
    /// from 0.60 to 0.26, which takes the most we may bid on P to 0.24, under
    /// the 0.25 we lead at; the answer is the one tick over the 0.20 bid that
    /// the limit still affords.
    #[test]
    fn a_queue_behind_us_does_not_hold_a_bid_the_hedge_no_longer_pays() {
        let (mut cx, fees, mut bb, q, _) = resting_at_25();
        let queued = (rests(&q, BookSide::Bid) + 500).to_string();
        bb.apply_snapshot(
            Venue::Kalshi, "K", vec![lvl("0.26", "500")], vec![lvl("0.99", "1")],
            2, 130_000_000_000, None,
        );
        pm(&mut bb, vec![lvl("0.25", &queued), lvl("0.20", "3")], 2, 130_000_000_000);
        assert_eq!(bid_target(&q, &mut cx, &fees, &bb), "0.21", "held a price past its limit");
    }

    /// The ask mirror of the limit guard. Kalshi's offer rises from 0.30 to
    /// 0.74, which takes the least we may ask on P to 0.76, over the 0.75 we
    /// lead at; the answer is the one tick under the 0.90 offer.
    #[test]
    fn a_queue_behind_us_does_not_hold_an_offer_the_hedge_no_longer_pays() {
        let (mut cx, fees, mut bb, mut q) = ask_fixture(vec![lvl("0.76", "3")]);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.price.as_str()), Some("0.75"), "{intents:?}");
        let queued = (rests(&q, BookSide::Ask) + 500).to_string();
        bb.apply_snapshot(
            Venue::Kalshi, "K", vec![lvl("0.20", "500")], vec![lvl("0.74", "500")],
            2, 130_000_000_000, None,
        );
        pm_asks(&mut bb, vec![lvl("0.75", &queued), lvl("0.90", "3")], 2, 130_000_000_000);
        assert_eq!(ask_target(&q, &mut cx, &fees, &bb), "0.89", "held an offer under its limit");
    }

    /// A quote that filled whole is gone, and the queue that was behind it is
    /// now somebody else's level. Without the fill reaching the quoter, the
    /// book below reads exactly like the hold above: a ghost of ours "leading"
    /// 500 lots at 0.25, held there with nothing of ours resting. With it the
    /// side re-enters, one tick over that foreign 0.25, as a fresh order rather
    /// than an amend of the one that filled.
    ///
    /// Not on the next event, though: the quote rested 20s, past the requote
    /// window counted from its place, and the fill restarts that window so
    /// the hedge can land before a second clip rests.
    #[test]
    fn a_quote_that_filled_whole_is_not_held_as_a_ghost() {
        let (mut cx, fees, mut bb, mut q, mut oid) = resting_at_25();
        let n = rests(&q, BookSide::Bid);
        let order = q.resting[&(1, BookSide::Bid)].order_id.clone();
        assert!(q.on_fill(&order, n, 120.0), "the fill was not this quoter's");
        assert!(!q.resting.contains_key(&(1, BookSide::Bid)), "kept a quote that filled whole");

        let mut intents = Vec::new();
        pm(&mut bb, vec![lvl("0.25", "500"), lvl("0.20", "3")], 2, 120_100_000_000);
        q.on_book(&mut cx, &fees, &bb, 120.1, &mut oid, &mut intents);
        assert!(quiet(&intents), "re-entered while the hedge was in flight: {intents:?}");

        pm(&mut bb, vec![lvl("0.25", "500"), lvl("0.20", "3")], 3, 135_100_000_000);
        q.on_book(&mut cx, &fees, &bb, 135.1, &mut oid, &mut intents);
        let p = place_on(&intents, "P").expect("re-entry");
        assert_eq!((p.price.as_str(), p.replaces.as_deref()), ("0.26", None), "{intents:?}");
    }

    /// A fill on a quote that JOINED a level means everything ahead of it
    /// there has traded, so it is at the front now. We join 100 lots at 0.25
    /// (the limit lands exactly on it), 20 more join behind us, and a taker
    /// takes 130: their 100, then 30 of ours. The hedge then improves so the
    /// limit could afford 0.26. Read as still joined, the 20 behind us net to
    /// 20 lots "ahead" and the quote steps over them to 0.26, giving up the
    /// front for a tick; first at its price, it holds.
    #[test]
    fn a_joined_quote_that_fills_is_at_the_front() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        let k = |bb: &mut BookBuilder, px: &str, seq: u64| {
            bb.apply_snapshot(
                Venue::Kalshi, "K", vec![lvl(px, "500")], vec![lvl("0.99", "1")],
                seq, 1_000_000_000, None,
            )
        };
        k(&mut bb, "0.27", 2);
        pm(&mut bb, vec![lvl("0.25", "100"), lvl("0.20", "3")], 1, 1_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.price.as_str()), Some("0.25"), "{intents:?}");
        assert!(!q.resting[&(1, BookSide::Bid)].first_at_price, "should have joined");
        let order = q.resting[&(1, BookSide::Bid)].order_id.clone();

        assert!(q.on_fill(&order, 30, 110.0));
        k(&mut bb, "0.60", 3);
        let level = (rests(&q, BookSide::Bid) + 20).to_string();
        pm(&mut bb, vec![lvl("0.25", &level), lvl("0.20", "3")], 2, 130_000_000_000);
        assert_eq!(bid_target(&q, &mut cx, &fees, &bb), "0.25", "stepped off the front");
    }

    /// Partly filled, the quote still leads whatever queued behind it. 40 lots
    /// join behind our 83 and 78 of ours fill: the level shows 45, under the 83
    /// we placed, and against that the quote would read as alone and retreat.
    /// Against the 5 still resting it leads 40.
    #[test]
    fn a_partly_filled_quote_still_holds_the_front_of_its_queue() {
        let (mut cx, fees, mut bb, mut q, mut oid) = resting_at_25();
        assert_eq!(rests(&q, BookSide::Bid), 83, "the fixture's clip moved");
        let order = q.resting[&(1, BookSide::Bid)].order_id.clone();
        assert!(q.on_fill(&order, 78, 120.0));
        assert_eq!(rests(&q, BookSide::Bid), 5);

        let mut intents = Vec::new();
        pm(&mut bb, vec![lvl("0.25", "45"), lvl("0.20", "3")], 2, 130_000_000_000);
        assert_eq!(bid_target(&q, &mut cx, &fees, &bb), "0.25", "retreated behind our own queue");
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert!(quiet(&intents), "{intents:?}");
    }

    /// A fill on an id that is not resting here (a superseded order, another
    /// relationship's quote) changes nothing.
    #[test]
    fn a_fill_on_an_order_that_is_not_resting_here_changes_nothing() {
        let (_, _, _, mut q, _) = resting_at_25();
        let n = rests(&q, BookSide::Bid);
        assert!(!q.on_fill("m-not-ours", n, 120.0));
        assert_eq!(rests(&q, BookSide::Bid), n);
    }
}

#[cfg(test)]
mod gap_override_tests {
    use super::tests_support::{cancel_on, fixture, lvl, place_on, pm_bid};
    use super::*;

    /// The hurdle the live engine runs, on a pair six months out: it asks
    /// 38c of lock a contract.
    fn six_months_out() -> (Cx, FeeSchedule, BookBuilder, Quoter) {
        let (mut cx, fees, bb, mut q) = fixture();
        q.set_apr(&mut cx, 125.0, Some(0.5));
        (cx, fees, bb, q)
    }

    fn lock(q: &Quoter, cx: &mut Cx, floor: f64) -> Option<String> {
        q.gap_margin(cx, floor, 20.0).map(|m| m.to_standard_notation_string())
    }

    /// The floor out to where 20%/yr held to resolution needs more than the
    /// floor, then that. And nothing at all where the hurdle is already the
    /// looser of the two, or where there is no hurdle to stand in for.
    #[test]
    fn the_gap_lock_is_the_floor_or_what_the_stuck_yield_needs() {
        let (mut cx, _, _, mut q) = six_months_out();
        assert_eq!(lock(&q, &mut cx, 0.10).as_deref(), Some("0.1"));
        q.set_apr(&mut cx, 125.0, Some(1.0));
        assert_eq!(lock(&q, &mut cx, 0.10).as_deref(), Some("0.1667"), "0.2/1.2");
        q.set_apr(&mut cx, 125.0, Some(2.0));
        assert_eq!(lock(&q, &mut cx, 0.10).as_deref(), Some("0.2857"), "0.4/1.4");

        q.set_apr(&mut cx, 125.0, Some(30.0 / 365.25));
        assert_eq!(lock(&q, &mut cx, 0.10), None, "at 30 days the hurdle asks 9.3c");
        q.set_apr(&mut cx, 125.0, Some(0.5));
        assert_eq!(lock(&q, &mut cx, 0.50), None, "a floor over the hurdle's 38c");
        q.set_apr(&mut cx, 0.0, Some(0.5));
        assert_eq!(lock(&q, &mut cx, 0.10), None, "no hurdle");
        q.set_apr(&mut cx, 125.0, None);
        assert_eq!(lock(&q, &mut cx, 0.10), None, "no resolve date");
    }

    /// THE CHANGE. Kalshi bids 0.60 and PM-US bids 0.40: a bid one tick over
    /// it locks about 17c. The hurdle wants 38c of a pair six months out and
    /// rests nothing; the override wants 10c and rests it, at no more than
    /// its room.
    #[test]
    fn the_gap_override_rests_a_wide_gap_the_hurdle_refuses() {
        let (mut cx, fees, mut bb, mut q) = six_months_out();
        pm_bid(&mut bb, "0.40", 2, 2_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_none(), "17c is not 125%/yr over six months");

        let gap = q.gap_margin(&mut cx, 0.10, 20.0).expect("the hurdle asks more than 10c");
        q.set_gap(Some((gap, 40)));
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        let p = place_on(&intents, "P").expect("17c clears a 10c floor");
        assert_eq!((p.side, p.price.as_str(), p.count), (BookSide::Bid, "0.41", 40));

        // And it stays: the next event neither pulls nor moves it.
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 102.0, &mut oid, &mut intents);
        assert!(intents.is_empty(), "{intents:?}");
    }

    /// A quote the hurdle admits is not the override's to size. A bid over
    /// 0.15 locks about 42c, which is 125%/yr over six months, and it rests
    /// the whole clip against an override with room for 10.
    #[test]
    fn a_quote_the_hurdle_admits_is_not_sized_by_the_override() {
        let (mut cx, fees, mut bb, mut q) = six_months_out();
        pm_bid(&mut bb, "0.15", 2, 2_000_000_000);
        let gap = q.gap_margin(&mut cx, 0.10, 20.0).unwrap();
        q.set_gap(Some((gap, 10)));
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        let p = place_on(&intents, "P").expect("42c clears the hurdle");
        assert_eq!((p.price.as_str(), p.count), ("0.16", 83));

        // ...and it is left alone for as long as the hurdle admits it.
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(intents.is_empty(), "{intents:?}");

        // The hedge moves 10c away: the same bid now locks about 32c, which
        // only the override admits, and 83 is more than it has room for.
        bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.50", "500")],
            vec![lvl("0.99", "1")], 3, 3_000_000_000, None);
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 102.0, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "{intents:?}");
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(10));
    }

    /// The floor is a floor: a bid over 0.52 would lock about 5c.
    #[test]
    fn a_gap_under_the_floor_is_still_refused() {
        let (mut cx, fees, mut bb, mut q) = six_months_out();
        pm_bid(&mut bb, "0.52", 2, 2_000_000_000);
        let gap = q.gap_margin(&mut cx, 0.10, 20.0).unwrap();
        q.set_gap(Some((gap, 40)));
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_none(), "{intents:?}");
    }

    /// Asks are priced by it too. Kalshi offers 0.40 and PM-US 0.70: an offer
    /// one tick under it locks about 27c, short of the hurdle's 38c.
    #[test]
    fn the_gap_override_prices_an_ask_too() {
        let (mut cx, fees, mut bb, mut q) = six_months_out();
        bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.01", "500")],
            vec![lvl("0.40", "500")], 2, 2, None);
        bb.apply_snapshot(Venue::PolymarketUs, "P", vec![lvl("0.01", "500")],
            vec![lvl("0.70", "500")], 2, 2, None);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_none(), "{intents:?}");

        let gap = q.gap_margin(&mut cx, 0.10, 20.0).unwrap();
        q.set_gap(Some((gap, 40)));
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        let p = place_on(&intents, "P").expect("27c clears a 10c floor");
        assert_eq!((p.side, p.price.as_str(), p.count), (BookSide::Ask, "0.69", 40));
    }

    /// Two sides of one pair price off the same gap: Kalshi 0.60 bid, 0.80
    /// offered, PM-US 0.30 bid, 0.45 offered, so an offer under Kalshi's and
    /// a bid over PM-US's both lock about 30c. Between them they rest the
    /// override's room and no more: 60 against the PM-US offer's 60, and the
    /// 40 that leaves.
    #[test]
    fn a_pairs_quotes_share_the_overrides_room() {
        let (mut cx, fees, mut bb, mut q) = six_months_out();
        bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.60", "500")],
            vec![lvl("0.80", "500")], 2, 2, None);
        bb.apply_snapshot(Venue::PolymarketUs, "P", vec![lvl("0.30", "500")],
            vec![lvl("0.45", "60")], 2, 2, None);
        let gap = q.gap_margin(&mut cx, 0.10, 20.0).unwrap();
        q.set_gap(Some((gap, 100)));
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        let k = place_on(&intents, "K").expect("an offer under Kalshi's");
        let p = place_on(&intents, "P").expect("a bid over PM-US's");
        assert_eq!((k.side, k.count), (BookSide::Ask, 60));
        assert_eq!((p.side, p.count), (BookSide::Bid, 40));
        assert_eq!(q.resting_ct(), 100);

        // And both stay: neither crowds the other out on the next event.
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(intents.is_empty(), "{intents:?}");
    }

    /// When the first side takes the whole room, the second rests nothing:
    /// not a remainder of nought.
    #[test]
    fn a_side_with_no_room_left_rests_nothing() {
        let (mut cx, fees, mut bb, mut q) = six_months_out();
        bb.apply_snapshot(Venue::Kalshi, "K", vec![lvl("0.60", "500")],
            vec![lvl("0.80", "500")], 2, 2, None);
        bb.apply_snapshot(Venue::PolymarketUs, "P", vec![lvl("0.30", "500")],
            vec![lvl("0.45", "500")], 2, 2, None);
        let gap = q.gap_margin(&mut cx, 0.10, 20.0).unwrap();
        q.set_gap(Some((gap, 60)));
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "K").map(|p| p.count), Some(60));
        assert!(place_on(&intents, "P").is_none(), "{intents:?}");
    }

    /// `pull_past_room` is the same rule without waiting for a book event.
    /// It takes off a quote only the override priced once that is more than
    /// the room left, and leaves one the hurdle admits however little room
    /// there is.
    #[test]
    fn pull_past_room_takes_off_only_what_the_override_priced() {
        let (mut cx, fees, mut bb, mut q) = six_months_out();
        let gap = q.gap_margin(&mut cx, 0.10, 20.0).unwrap();
        q.set_gap(Some((gap, 100)));
        pm_bid(&mut bb, "0.40", 2, 2_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(83), "17c, the override's");

        let mut intents = Vec::new();
        q.pull_past_room(&mut cx, &fees, &bb, 101.0, &mut intents);
        assert!(intents.is_empty(), "83 fits a room of 100: {intents:?}");
        q.set_gap(Some((gap, 50)));
        q.pull_past_room(&mut cx, &fees, &bb, 101.0, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "83 against room for 50: {intents:?}");

        // The same quote at 42c is the hurdle's, and stays with no room at all.
        pm_bid(&mut bb, "0.15", 3, 3_000_000_000);
        q.set_gap(Some((gap, 100)));
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(83));
        q.set_gap(None);
        let mut intents = Vec::new();
        q.pull_past_room(&mut cx, &fees, &bb, 131.0, &mut intents);
        assert!(intents.is_empty(), "{intents:?}");
    }

    /// Two years out the floor is not enough: 20%/yr held to resolution needs
    /// 29c. A 17c gap rests nothing, and a 32c one does.
    #[test]
    fn far_enough_out_the_stuck_yield_asks_more_than_the_floor() {
        let (mut cx, fees, mut bb, mut q) = fixture();
        q.set_apr(&mut cx, 125.0, Some(2.0));
        let gap = q.gap_margin(&mut cx, 0.10, 20.0).unwrap();
        q.set_gap(Some((gap, 40)));
        pm_bid(&mut bb, "0.40", 2, 2_000_000_000);
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_none(), "17c: {intents:?}");

        pm_bid(&mut bb, "0.25", 3, 3_000_000_000);
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(40), "32c: {intents:?}");
    }

    /// The override is left less room than a quote it priced rests. The quote
    /// comes off on the next event, inside the requote throttle, and the side
    /// comes back at what fits.
    #[test]
    fn a_quote_resting_more_than_the_room_left_comes_off_promptly() {
        let (mut cx, fees, mut bb, mut q) = six_months_out();
        pm_bid(&mut bb, "0.40", 2, 2_000_000_000);
        let gap = q.gap_margin(&mut cx, 0.10, 20.0).unwrap();
        q.set_gap(Some((gap, 40)));
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(40));

        q.set_gap(Some((gap, 10)));
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "40 resting against room for 10: {intents:?}");
        assert!(place_on(&intents, "P").is_none(), "{intents:?}");

        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 130.0, &mut oid, &mut intents);
        assert_eq!(place_on(&intents, "P").map(|p| p.count), Some(10));
    }

    /// A new hurdle clears the override, and a quote that only the override
    /// priced does not outlive it.
    #[test]
    fn a_new_hurdle_clears_the_override_and_pulls_what_it_priced() {
        let (mut cx, fees, mut bb, mut q) = six_months_out();
        pm_bid(&mut bb, "0.40", 2, 2_000_000_000);
        let gap = q.gap_margin(&mut cx, 0.10, 20.0).unwrap();
        q.set_gap(Some((gap, 40)));
        let (mut oid, mut intents) = (0u64, Vec::new());
        q.on_book(&mut cx, &fees, &bb, 100.0, &mut oid, &mut intents);
        assert!(place_on(&intents, "P").is_some());

        q.set_apr(&mut cx, 125.0, Some(0.5));
        assert!(q.gap().is_none());
        let mut intents = Vec::new();
        q.on_book(&mut cx, &fees, &bb, 101.0, &mut oid, &mut intents);
        assert!(cancel_on(&intents, "P").is_some(), "{intents:?}");
    }

    /// Under [`MIN_CLIP`] the hedge could not be sized, so there is nothing
    /// to install.
    #[test]
    fn room_for_less_than_a_min_clip_installs_nothing() {
        let (mut cx, _, _, mut q) = six_months_out();
        let gap = q.gap_margin(&mut cx, 0.10, 20.0).unwrap();
        q.set_gap(Some((gap, MIN_CLIP - 1)));
        assert!(q.gap().is_none());
        q.set_gap(Some((gap, MIN_CLIP)));
        assert_eq!(q.gap().map(|(_, room)| room), Some(MIN_CLIP));
    }
}
