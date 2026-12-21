//! The engine's risk view — the [`RiskGate`] the quoters consult.
//!
//! `arb_core::risk::check_order` is the pure fold (ported with fixtures); this
//! is the state it folds over. The engine owns it because exposure is a
//! whole-book quantity: a per-quoter copy would let each relationship spend the
//! same headroom.
//!
//! SHARING THE MAP WAS NEVER ENOUGH, though, and that sentence used to stop
//! here. Exposure moved only in [`RiskView::record_open`], whose only live
//! caller is the FILL path, so the shared view was a shared SNAPSHOT: the
//! quoter consulted it once per (leg, side), rested the order, and every other
//! quoting relationship consulted the identical number. Let a class hold one
//! clip of headroom: the first quote passes, rests, and every other quoting
//! relationship x 2 legs x 2 sides passes against that same unchanged figure —
//! and all those orders are live at the venue at the same time. The cap
//! bounded the ORDER ENTRY RATE, not the capital. So an
//! allowed check now RESERVES its clip against the (market, side) the order
//! rests on, and the reservation is folded into the exposure the NEXT check
//! sees. Every way one is given back is enumerated on the `reserved` field
//! below — not linked, because it is private and the link would be dead.
//!
//! WHICH CAPS A RESERVATION CHARGES. The class and global caps bound capital,
//! and a resting quote commits capital, so they count it — but only up to a
//! burst of [`RESTING_BURST_CT`] contracts, since resting quotes fill a few at a
//! time and each fill pulls what no longer fits. The per-relationship
//! tail cap, the topic budget and the per-event loss cap bound what a rule
//! divergence can cost, and only a filled contract can lose that money, so they
//! read fills. Those three are lines we stop adding at, not hard maxima: quotes
//! admitted side by side can overfill them, and the fill that reaches one pulls
//! whatever the gate would no longer admit (`Quoter::pull_refused`). A take-take
//! IOC is a fill in flight and counts as filled. What bounds the overfill is the
//! pull on every fill and the cash check: resting quotes charge the venue their
//! fills would have to hedge on, up to the same burst, and a fill's hedge stays
//! charged in full until a balance reading that began after it. A hedge still
//! unsent at that reading drops out of the charge, and the naked limit bounds
//! those.
//!
//! Config comes from the same files the Python runner used (`config/exec.yaml`,
//! `config/topics.yaml`) so the caps are one source of truth, not a second
//! transcription.

use arb_core::model::{BookSide, Venue};
use arb_core::quoter::{RiskGate, RiskVerdict};
use arb_core::risk::{check_order, event_of, ConfigIn, ExposureIn, Input, RelIn, TopicIn};
use arb_core::scan::{Rel, RelType};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Python `RiskConfig` defaults (src/arbbot/risk/manager.py:37-59). Only
/// bankroll and per_class_cap are file-driven; the rest are code defaults there
/// and are pinned here so the two cannot drift silently.
const TAIL_FRACTION: &str = "0.02";
const PER_REL_CAP: &str = "300";
const GLOBAL_CAP: &str = "0.50";
/// The share of NET ASSET VALUE this engine may hold as open positions, when
/// the venues have told us what the cash actually is (see
/// [`RiskView::live_cash`]).
///
/// REPLACES A CEILING THAT WAS HALF THE BOOK BY CONSTRUCTION. `GLOBAL_CAP`
/// 0.50 times a hand-typed `bankroll_usd: 980` capped deployment at $490
/// against a measured NAV of $1,001 — so roughly half of NAV could never be
/// deployed at all, whatever the opportunity, and $603 sat in cash earning
/// nothing while the deployed half carried 23.31%/yr.
///
/// It is also SELF-CORRECTING in a way a constant is not: NAV is cash plus the
/// book, and deploying moves a dollar from one to the other, so the ceiling
/// does not move as capital is put to work — it moves when we make or lose
/// money, which is when it should.
///
/// 0.85 rather than 1.0 leaves an operational buffer: cash to take the second
/// leg on concurrent fills, and room under the naked legs
/// `positions_recon` is carrying. It is NOT a venue-solvency judgement; that
/// would be a much larger number to argue about.
const TARGET_DEPLOY: &str = "0.85";
const OVERFLOW_MIN_APR: &str = "0.12";
const OVERFLOW_FRAC: &str = "0.10";
/// What one EVENT may lose before we stop adding to it, as a fraction of NAV.
/// Geoff, 2026-09-26: "15% of nav for both per event max loss and naked limit
/// seem fine to me." It reads fills, so quotes filling together can overshoot
/// it; Geoff, 2026-10-30: "i am okay with the 15% per-event limit becoming a
/// 'stop adding'."
///
/// An event is every relationship on one question (see [`event_of`]), and its
/// loss is counted in contracts, the gate's ~$1 basket. A hedged basket loses
/// roughly its whole cost if the two venues settle it differently, and every
/// candidate in one event shares that settlement. So this bounds the tail, not
/// the expected loss.
///
/// A divergence has two branches, and a standard basket and an inverse one on
/// the same pair lose in opposite ones, so each relationship is charged its
/// worse branch ([`Tail::worst`]), not the sum of both. Summed across the
/// event's relationships, as if every one diverged against us at once.
///
/// Applied in `RiskView::assess` and not in `arb_core::risk::check_order`,
/// whose decisions are pinned against the Python fixtures.
const PER_EVENT_LOSS: f64 = 0.15;
/// The most the unhedged legs may lose between them, book-wide, as a fraction
/// of NAV. Same approval as [`PER_EVENT_LOSS`].
///
/// Over it, NOTHING new opens anywhere: every new basket is one more leg that
/// can be left naked. Nothing is flattened to get back under, either. Geoff
/// holds naked tails and waits for the hedge or the sell-back ("a 2c drift is
/// the exact type of thing i would expect to drift back"), so the limit stops
/// the tail from growing and leaves the ones we hold to the hedge loop.
const NAKED_LIMIT: f64 = 0.15;

#[derive(Default)]
struct Exposure {
    by_rel: HashMap<String, f64>,
    by_class: HashMap<String, f64>,
    by_topic: HashMap<String, f64>,
}

/// Which way a basket on a two-venue equivalent pair points. Standard is long
/// Kalshi YES + short the other venue's YES; inverse is the reverse.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Direction {
    Standard,
    Inverse,
}

/// The basket a fill of this order opens: buying Kalshi YES, or selling the
/// other venue's YES, opens a standard one. None for any other relationship
/// shape and for a check that names no side; the event cap counts those in
/// both branches.
fn direction_of(rel: &Rel, venue: Venue, side: Option<BookSide>) -> Option<Direction> {
    let kalshi_legs = rel.legs.iter().filter(|l| l.venue == Venue::Kalshi).count();
    if rel.rtype != RelType::CrossVenueEquivalent || rel.legs.len() != 2 || kalshi_legs != 1 {
        return None;
    }
    Some(match (venue == Venue::Kalshi, side?) {
        (true, BookSide::Bid) | (false, BookSide::Ask) => Direction::Standard,
        (true, BookSide::Ask) | (false, BookSide::Bid) => Direction::Inverse,
    })
}

/// One relationship's exposure as the per-event cap sees it, in contracts.
#[derive(Default, Clone, Copy, Debug)]
struct Tail {
    /// Filled baskets the ledger says are standard / inverse.
    standard: f64,
    inverse: f64,
    /// What loses in BOTH branches: filled contracts the ledger has not given
    /// a direction, and unfilled orders of no known direction.
    either: f64,
    /// In-flight IOCs, and the order being assessed, that would open a standard
    /// / inverse basket. Each counts only in the branch it loses in, and never
    /// offsets: it may not fill.
    unfilled_standard: f64,
    unfilled_inverse: f64,
}

impl Tail {
    /// What a standard-losing / inverse-losing divergence costs.
    fn branches(&self) -> (f64, f64) {
        (
            self.either + self.standard + self.unfilled_standard - self.inverse,
            self.either + self.inverse + self.unfilled_inverse - self.standard,
        )
    }

    /// The worse branch. Never negative: the two sum to the unfilled orders
    /// plus twice `either`.
    fn worst(&self) -> f64 {
        let (s, i) = self.branches();
        s.max(i)
    }

    fn rest(&mut self, dir: Option<Direction>, qty: f64) {
        match dir {
            Some(Direction::Standard) => self.unfilled_standard += qty,
            Some(Direction::Inverse) => self.unfilled_inverse += qty,
            None => self.either += qty,
        }
    }
}

/// The (relationship, market, side) one resting quote sits on. There is at most
/// one of ours per slot — that is what `Quoter::resting` is keyed by — so a
/// reprice REPLACES its own reservation rather than stacking a second one.
type Slot = (String, String, BookSide);

/// What a slot holds against the caps: its class, its contracts, the basket a
/// fill of it opens, and the venue that fill would have to hedge on.
type Reservation = (&'static str, f64, Option<Direction>, Option<Venue>);

/// Where resting quotes sit in `by_relationship`. No relationship has this id,
/// so the per-relationship cap never reads it and the global cap's sum does.
const RESTING_QUOTES: &str = "(resting quotes)";

/// How a take-take IOC's reservation is told from a resting quote's: the slot's
/// market is this prefix and the order id.
const IOC_SLOT: &str = "ioc/";

/// The most resting-quote contracts the class cap, the global cap and each
/// hedge venue's cash count, however many rest: three full maker clips.
///
/// A resting quote spends nothing until it fills, and each fill pulls whatever
/// the gate would no longer admit (`Quoter::pull_refused`), so what the
/// reservation has to cover is the fills that land before those cancels do.
/// Counting every resting quote in full assumed they all fill at once. Over
/// every maker fill in the ledger to 2026-11-05, no 60s window held more than
/// two pairs (25 contracts) and no second more than 58 contracts on one pair;
/// three clips is over twice the worst of those, and the 15% of NAV the global
/// cap leaves uncommitted sits above it.
const RESTING_BURST_CT: f64 = 3.0 * arb_core::quoter::MAX_CLIP as f64;

/// How old a balance figure may be and still authorise spending, whatever its
/// provenance. Three poll cycles (`main::BALANCE_POLL` is 60s).
///
/// `maker_exit::VIEW_MAX_AGE`'s number and its reasoning: one missed cycle is
/// ordinary — a 503, a background token bucket spent by the fill
/// reconciliation — and refusing on it would make the gate flap; three missed
/// in a row is an endpoint that is down, and the honest answer to "how much
/// cash have we got" from a venue that has not spoken in three minutes is not
/// the last number it gave.
///
/// WHAT EXPIRY ACTUALLY COSTS (retracting this comment's own first draft, which
/// said "costs entries and can never strand a leg" and was half right). The
/// second half stands: [`RiskGate::check`] gates OPENING, the hedge path
/// consults risk nowhere, so no leg can be left half-done by a refusal. The
/// first half was too kind. A refusal does not merely withhold NEW quotes —
/// `arb_core::quoter` starts a clock on any (leg, side) that wants to move its
/// price while the gate refuses, and after `CAP_REFUSAL_PULL_S` (30s) of that
/// it CANCELS the resting order rather than leave it fillable at a price the
/// quoter has rejected (pinned by
/// `quoter::risk_gate_tests::a_cap_refusal_that_outlives_the_pull_delay_pulls_the_stale_quote`).
/// So past this bound the book does not go quiet, it goes progressively FLAT:
/// every quote whose fair price drifts for 30 continuous seconds comes off, one
/// cancel each. Only quotes the book still agrees with survive, and they
/// survive precisely because they are not stale, until the next entry fill takes
/// them off too: `Quoter::pull_refused` finds the gate refusing every one.
///
/// The bound stays 180s in light of that, and the asymmetry is why. De-quoting
/// is recoverable and self-reversing — the moment a reading lands, every side
/// re-posts on its next book event — whereas spending against a figure that has
/// stopped tracking the account is the C13 defect this whole path exists to
/// remove, and it is not recoverable: the money is gone. A shorter bound would
/// pull the book on an ordinary 503; a longer one buys quoting time with
/// somebody else's cash.
pub const BALANCE_MAX_AGE: Duration = Duration::from_secs(180);

/// Where the cash the gate spends against came from.
///
/// A STALE READING IS NOT A MISSING ONE, and this type exists so a caller
/// cannot collapse the two — `taketake::Bar`'s rule, for the same reason. The
/// tempting collapse here is "fall back to `--balance` when the poll goes
/// quiet", which re-arms the exact defect the poll was added to remove the
/// moment the endpoint flaps, and does it silently.
///
/// AND "NOBODY IS POLLING" IS NOT "THE POLL HAS NOT ANSWERED YET", which is the
/// second split and the reason there are three variants rather than two. An
/// armed run that expects a reading and has never got one is in trouble; a
/// bench, a replay or the unarmed shadow is not, because it holds no
/// credentials and was never going to poll anything.
enum Cash {
    /// `--balance`, hand-typed on the command line, on a run where NOTHING is
    /// expected to replace it: bench, replay, and the unarmed shadow, none of
    /// which hold credentials. It carries no age because there is nothing to
    /// age it against — no reading is coming — so it never expires. That is not
    /// a hole in the fail-closed rule: those runs place no orders at all, or
    /// place them against a declaration an operator typed knowing it was one.
    Declared(Vec<(String, String)>),
    /// `--balance` on a run that IS polling and has not yet been answered.
    /// `since` is when the poll was armed, and the seed expires at
    /// [`BALANCE_MAX_AGE`] like any other figure.
    ///
    /// WITHOUT THIS THE FAIL-CLOSED GUARANTEE DID NOT EXIST UNTIL THE FIRST
    /// SUCCESSFUL POLL. `Declared` never ages, so an armed run whose poll never
    /// once succeeded — wrong credentials, a dead endpoint, a geoblock — sat on
    /// the hand-typed C13 constant for as long as it stayed up, which is
    /// exactly the defect the poll was added to remove, and the gauges called
    /// it `declared` as though that were fine.
    ///
    /// The bound is [`BALANCE_MAX_AGE`] and not something shorter even though
    /// the seed is only meant to cover ONE venue round trip (the first interval
    /// tick fires immediately). One number, one rule: the gate never spends
    /// against a figure nothing has refreshed in three minutes, and it does not
    /// matter whether that figure came from a venue or from a command line. A
    /// tighter bound here would also punish a slow first cycle harder than it
    /// punishes an endpoint that died after answering once, which is backwards
    /// — the second run has at least proved the credentials work.
    Seed { pairs: Vec<(String, String)>, since: Instant },
    /// What the venues themselves last said, and when they said it.
    Live { pairs: Vec<(String, String)>, at: Instant },
}

pub struct RiskView {
    bankroll: String,
    venue_capital: Mutex<Option<Option<f64>>>,
    per_class_cap: String,
    topics: Vec<(String, String, Option<String>)>, // family, budget, only_below_util
    default_topic_budget: Option<String>,
    default_only_below_util: Option<String>,
    /// Why the topic caps cannot be trusted, when they cannot. Set only for a
    /// `topics.yaml` that EXISTS and is damaged; the budgets are then $0, which
    /// refuses every order rather than granting every family unlimited room.
    topics_corrupt: Option<String>,
    /// Why the bankroll and class cap cannot be trusted, when they cannot. Both
    /// are then $0 — see `Caps::corrupt`.
    caps_corrupt: Option<String>,
    /// venue -> available cash, and where that number came from. No pairs means
    /// the per-venue cash check sees $0 and refuses everything, so a source
    /// that cannot answer fails closed, which is the right direction. BOTH of
    /// a basket's legs are checked against this (see `venue_costs`), so a venue
    /// missing from it closes every relationship that touches it.
    ///
    /// NO LONGER A HAND-TYPED CONSTANT ON AN ARMED RUN (audit C13, retracted).
    /// It used to be `--balance kalshi=340.09` and nothing else — passed in the
    /// unit file, never decremented as capital deployed — so the gate caught
    /// "that venue is not funded at all" and never "we have spent our cash".
    /// `main::spawn_balance_poll` now reads both venues on a 60s tick and
    /// installs the real spendable figure through
    /// [`RiskView::set_live_balances`]; `--balance` is the seed that covers the
    /// first round trip, and remains the whole story for the unarmed shadow,
    /// which holds no credentials to read anything with.
    ///
    /// Behind a `Mutex` because [`RiskGate::check`] takes `&self` through an
    /// `Arc` — it joins `exposure`, `reserved` and `checked` below for exactly
    /// that reason.
    balances: Mutex<Cash>,
    /// rel id -> oracle_risk, from the registry. It scales the per-rel cap and
    /// is not carried on `Rel`, so it is looked up by id.
    oracle_risk: HashMap<String, String>,
    exposure: Mutex<Exposure>,
    /// Which ledger closes have already been taken out of `exposure`, keyed
    /// exactly as `ledger::closed_lots` keys them.
    ///
    /// THIS IS THE OTHER HALF OF [`Self::record_open`], and the reason it is a
    /// SET rather than a subtraction at the exit sites. Exposure used to move
    /// in one direction only: `record_open` is `+=`, there was no
    /// `record_close`, and so a basket this process exited went on being
    /// charged against its relationship, class and topic for the rest of the
    /// run. The budget came back solely at the next restart, when
    /// `main::seed_exposure_from_ledger` re-read the netted ledger — which is
    /// what made "exit, restart, redeploy" the loop, and what let ONE topic sit
    /// at `185+5 > 185` against 175 contracts actually held, refusing every
    /// order the engine tried to place for hours.
    ///
    /// Releasing from the LEDGER rather than from the exit path is what makes
    /// this complete. There is more than one way a basket closes — the maker
    /// exit, venue-truth naked-leg completion, the settlement sweeper, a
    /// correction appended by hand — and a `record_close` call bolted to each
    /// would be one `git grep` away from missing the next one. Every one of
    /// them appends an `unwound` record, so reading the ledger catches all of
    /// them, including the ones written by other processes entirely.
    ///
    /// SEEDED FULL, NOT EMPTY. The startup seed already folds `unwound`
    /// against `open`, so every close the ledger holds at startup is ALREADY
    /// absent from the seeded figure. Beginning with an empty set would
    /// subtract the whole close history a second time on the first poll and
    /// drive exposure to zero, which is why `main` fills this in the same
    /// breath as the seed (see [`Self::seed_released`]).
    released: Mutex<HashSet<(String, u64)>>,
    /// Capital COMMITTED by a quote that is resting and has not filled, by the
    /// slot it rests on. Every `check` folds it into the class and global caps,
    /// so that headroom can be spent only once, and into the cash its hedge
    /// would need. The tail caps read fills; see the module header.
    ///
    /// EVERY WAY A RESTING QUOTE GOES AWAY, and which of them releases:
    ///   * FILLED — `consume`, from the engine's fill path, moves the filled
    ///     contracts out of the reservation and into real exposure
    ///     (`record_open`). A partial fill leaves the remainder reserved,
    ///     because the remainder is still resting. A quote that filled whole is
    ///     dropped by `Quoter::on_fill`, which releases the slot `consume` has
    ///     just emptied. YES.
    ///   * CANCELLED — `Quoter::on_book`'s cancel arm calls `release` as it
    ///     drops its `resting` entry. YES.
    ///   * PULLED FOR A STALE CAP REFUSAL — `CAP_REFUSAL_PULL_S` (#35) takes a
    ///     quote off when the caps have refused its replacement for long
    ///     enough. YES, and it is the release that matters most: the quote is
    ///     coming off BECAUSE capital is scarce, so leaking it there ratchets
    ///     the cap shut exactly when it is already jammed.
    ///   * PULLED BY A FILL — `Quoter::pull_refused` takes off what the gate
    ///     stops admitting once a fill moves the exposure. YES.
    ///   * REPLACED (an amend) — the new check writes the SAME slot, so the
    ///     old reservation is overwritten rather than leaked, and the check
    ///     that authorises the amend does not count the quote it is replacing
    ///     against itself. YES.
    ///   * SWEPT AT A HALT — `Quoter::cancel_all` releases every slot it pulls,
    ///     and it has exactly two callers: `kill_tick` and `pull_quotes` (the
    ///     feed-stale pull). YES, and they are what drains this map several
    ///     times an hour on a live feed. The SHUTDOWN sweep is not one of them
    ///     — `spawn_shutdown_sweep` is a venue-level cancel that touches no
    ///     quoter — but the process is exiting, so the map goes with it. The
    ///     venue `SweepAndVerify` that follows a halt reaches orders we hold no
    ///     id for; those were released when the quoter last dropped them, or
    ///     belong to a previous process.
    ///   * REJECTED BY THE VENUE — NO, and this one cannot be closed here. A
    ///     rejected place produces no engine event at all (`exec.rs` counts
    ///     `exec_failed` and tells the engine nothing), so the QUOTER still
    ///     believes it rests. The reservation therefore lasts exactly as long
    ///     as that belief and is released by the cancel or the amend the next
    ///     book event on that market produces. It over-reserves, which refuses
    ///     rather than permits; it is unbounded only for a market whose feed
    ///     goes silent forever, which is the pre-existing "market goes quietly
    ///     dark" defect and not a new one.
    ///   * ORPHANED BY A LOST ACK — `recover_place` adopts the order and emits
    ///     an `order_ack`, so the order really is resting and the reservation
    ///     is correct. A recovery that finds nothing is the rejected case.
    ///
    /// Armed take-take IOCs use separate `ioc/<order-id>` slots. Fills consume
    /// them and terminal venue reads release the unfilled remainder. Unknown
    /// execution outcomes keep their reservation; dry-run checks reserve nothing.
    reserved: Mutex<HashMap<Slot, Reservation>>,
    /// Hedges minted by a fill and not yet in a balance reading: when, the venue
    /// the hedge spends, and contracts. A fill leaves `reserved` at once, or had
    /// already left it if its cancel lost the race, and the balance shows the
    /// hedge only at the next poll, so until then this keeps that cash charged.
    hedges_unread: Mutex<Vec<(Instant, &'static str, f64)>>,
    /// Open baskets by direction, `(standard, inverse)`, from the ledger
    /// (`ledger::open_by_direction`), refreshed with each ledger read. What
    /// `exposure` holds beyond it — a fill the ledger has not booked yet, an
    /// undischarged hedge — has no direction, and the event cap counts it in
    /// both branches.
    directed: Mutex<HashMap<String, (f64, f64)>>,
    /// Counts, for the stats line. Rejections are not errors — a gate that
    /// never fires is a gate nobody can see working.
    pub checked: Mutex<(u64, u64)>, // (allowed, rejected)
    /// Worst-case loss of every naked leg, in dollars, as the engine's hedge
    /// loop last computed it (`engine::hedge::naked_worst_usd`). `None` means
    /// nothing has published one yet, and bench/replay never does, because it
    /// has no hedge loop. So the naked limit is not checked at all there,
    /// rather than checked against a zero nobody measured.
    naked_worst: Mutex<Option<f64>>,
}

/// What BOTH cap loaders in this file accept as a number.
///
/// They used to disagree: the topic loader took `60` or `"60"`, the exec loader
/// took only `60` and silently kept its compiled-in default for `"60"` — so the
/// same quoting, in the same format, in the same directory, meant "that is the
/// cap" in one file and "your edit did nothing" in the other. Quoting is an
/// editing accident, not a semantic.
///
/// A string that is not a number is not a number, in either file: the value is
/// carried to `arb_core::risk` as a decimal STRING and parsed there under an
/// `expect`, so `"none"` would panic the gate mid-run rather than refuse. Same
/// for `nan`/`inf`, which `f64::from_str` and libdecnumber both accept: an
/// infinite cap is no cap, and NaN refuses everything by accident rather than
/// by design. The string is TRIMMED before it is returned, not merely before it
/// is validated — `"500 "` is a decimal to a human and to `f64::from_str`, but
/// libdecnumber's numeric-string syntax admits no surrounding whitespace.
///
/// None therefore means "not a usable number", which is NOT the same question
/// as "was the key there" — see `unusable`.
fn num(v: Option<&serde_yaml::Value>) -> Option<String> {
    let v = v?;
    let n = v
        .as_str()
        .map(|s| s.trim().to_string())
        .or_else(|| v.as_f64().map(|f| f.to_string()))?;
    n.parse::<f64>().ok().filter(|f| f.is_finite()).map(|_| n)
}

/// The key is PRESENT and its value is not a usable number.
///
/// `num` answers None to both "no such key" and "unusable value", and for the
/// caps those two collapse safely: either way there is no cap, and no cap is
/// damage. For `only_below_util` they are OPPOSITES. Absent means "this family
/// has no utilisation gate", which is a configuration. Unusable must mean
/// damage, because the gate is a RESTRICTION and `arb_core::risk` applies it
/// under `if let Some(gate_s) = gate` — a None there does not fail closed, it
/// deletes the check. `only_below_util: 50%` is exactly the typo the field's
/// own units invite, and the live config/topics.yaml carries two of these.
fn unusable(v: Option<&serde_yaml::Value>) -> bool {
    v.is_some() && num(v).is_none()
}

/// The per-topic caps, or the reason they cannot be trusted.
#[derive(Default)]
struct Topics {
    list: Vec<(String, String, Option<String>)>, // family, budget, only_below_util
    default_budget: Option<String>,
    default_gate: Option<String>,
    corrupt: Option<String>,
}

impl Topics {
    /// FAIL CLOSED. A damaged cap file must not widen a cap, so the default
    /// budget becomes $0: every topic — including `other` — then has no room and
    /// every check refuses. The engine still STARTS, deliberately: a process
    /// that runs and refuses can still sweep the book it inherited and can still
    /// answer the kill switch, where one that will not start leaves the previous
    /// run's quotes resting.
    fn corrupt(why: String) -> Topics {
        eprintln!("[risk] TOPIC CAPS UNUSABLE: {why}");
        eprintln!(
            "[risk] every per-topic budget is forced to $0 — no order of nonzero size will \
             pass the gate until config/topics.yaml is repaired (it is gitignored; git \
             cannot restore it)"
        );
        Topics {
            list: Vec::new(),
            default_budget: Some("0".to_string()),
            default_gate: None,
            corrupt: Some(why),
        }
    }
}

/// `config/topics.yaml` -> caps.
///
/// This used to return empty on BOTH read failure and parse failure, which
/// deleted every per-topic budget AND the low-utilisation gate — the only cap
/// file in the system that widened when it broke, and the only one git cannot
/// restore. Today it is what keeps the france/unlisted families closed.
///
/// The two failures are now distinguished on purpose:
///   * ABSENT is a configuration — "no per-topic budgets". The per-rel, class,
///     global and per-venue cash caps all still apply, so absence narrows the
///     rule set rather than removing the ceiling.
///   * PRESENT AND UNUSABLE is damage — unreadable, unparseable, not a mapping,
///     missing `default_topic_budget`, or carrying a named family with no
///     budget. A truncated file still parses as valid YAML, so "parsed" is not
///     "intact". Damage fails closed.
fn topics_from_yaml(path: &str) -> Topics {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("[risk] no {path}: running with NO per-topic budgets");
            return Topics::default();
        }
        // Exists but cannot be read (permissions, EIO): not a configuration.
        Err(e) => return Topics::corrupt(format!("cannot read {path}: {e}")),
    };
    let doc = match serde_yaml::from_str::<serde_yaml::Value>(&text) {
        Ok(d) => d,
        Err(e) => return Topics::corrupt(format!("{path} does not parse: {e}")),
    };
    if doc.as_mapping().is_none() {
        // An empty or truncated-to-nothing file parses as YAML null, which the
        // old code read as "no budgets configured".
        return Topics::corrupt(format!("{path} is not a mapping (empty or truncated?)"));
    }
    let mut out = Vec::new();
    if let Some(t) = doc.get("topics") {
        let Some(list) = t.as_sequence() else {
            return Topics::corrupt(format!("{path}: `topics` is not a list"));
        };
        for (i, t) in list.iter().enumerate() {
            let Some(family) = t.get("family").and_then(|f| f.as_str()) else {
                return Topics::corrupt(format!("{path}: topic #{} has no `family`", i + 1));
            };
            // Skipping this entry — what the old code did — silently deleted
            // that family's cap, which is UNLIMITED for the family somebody
            // took the trouble to name.
            let Some(budget) = num(t.get("budget_usd")) else {
                return Topics::corrupt(format!(
                    "{path}: topic `{family}` has no usable `budget_usd`"
                ));
            };
            // ...and a gate that cannot be READ is not a family without a gate.
            if unusable(t.get("only_below_util")) {
                return Topics::corrupt(format!(
                    "{path}: topic `{family}` has an unusable `only_below_util`"
                ));
            }
            out.push((family.to_string(), budget, num(t.get("only_below_util"))));
        }
    }
    // A file that exists MUST carry `default_topic_budget`. Without it,
    // `arb_core::risk`'s `if let Some(budget)` skips the topic check entirely
    // and the `other` catch-all — where every relationship not matching a named
    // family lands — is uncapped, along with the utilisation gate.
    //
    // This is the likeliest damage of all, and the first version of this fix
    // missed it: the live file ENDS with its two `default_*` keys, so a write
    // cut short (or an editor saving half) leaves a valid SHORTER `topics:`
    // list and drops both defaults. `out` is then non-empty, so an
    // `out.is_empty()` guard never fires: verified A/B on one order — 40 open on
    // xvus-france-pres-27, asking 25 more against a $60 family budget — refused
    // on the intact file, ALLOWED on the tail-truncated one, with `describe()`
    // reporting a contented `topics 1`. Failing closed only when a NAMED family
    // lacks a budget while failing open when the unnamed catch-all does is the
    // wrong way round: `other` is the default destination for everything.
    let default_budget = num(doc.get("default_topic_budget"));
    if default_budget.is_none() {
        return Topics::corrupt(format!(
            "{path} has no `default_topic_budget`, which leaves the `other` \
             catch-all uncapped (truncated at the tail?)"
        ));
    }
    // The catch-all's gate, which covers every family without one of its own.
    if unusable(doc.get("default_only_below_util")) {
        return Topics::corrupt(format!(
            "{path} has an unusable `default_only_below_util`, which would delete the \
             utilisation gate for every family that does not set its own"
        ));
    }
    Topics {
        list: out,
        default_budget,
        default_gate: num(doc.get("default_only_below_util")),
        corrupt: None,
    }
}

/// The bankroll and the class cap, or the reason they cannot be trusted.
struct Caps {
    bankroll: String,
    per_class: String,
    corrupt: Option<String>,
}

impl Caps {
    /// FAIL CLOSED, the same rule and the same reasoning as `Topics::corrupt`.
    /// The bankroll becomes $0, and the class cap and the global cap are both
    /// fractions of it (`bankroll * per_class_cap`, `bankroll * 0.50`), so every
    /// order of nonzero size is refused.
    ///
    /// The engine still STARTS, and here that matters MORE than it does for
    /// topics: `arm_venues` exits with code 9 the moment a precondition is
    /// unmet, and it does so BEFORE `startup_sweep` runs. A cap file that
    /// refused to arm would therefore leave the previous run's quotes resting on
    /// the venue with nothing owning them — the exact 2026-07-28 orphan. A
    /// process that runs and refuses cancels the book it inherited, answers the
    /// kill switch, and sweeps on the way out.
    fn corrupt(why: String) -> Caps {
        eprintln!("[risk] CAPITAL CAPS UNUSABLE: {why}");
        eprintln!(
            "[risk] bankroll and per_class_cap are forced to $0 — the class and global caps \
             are both fractions of the bankroll, so no order of nonzero size will pass the \
             gate until config/exec.yaml is repaired (it IS tracked: `git checkout` it)"
        );
        Caps { bankroll: "0".to_string(), per_class: "0".to_string(), corrupt: Some(why) }
    }
}

/// `config/exec.yaml` -> the bankroll and the class cap.
///
/// This used to be four `if let`s with no `else`, each falling back to a
/// compiled-in `980` / `0.35`, and it is the OUTERMOST cap: the bankroll scales
/// both the class cap and the global cap, and nothing sits behind it. Four
/// distinct failures all read as "980 is what the file says":
///   * the file cannot be read (permissions, EIO, a `--exec-config` typo),
///   * it does not parse (a 5-line file caught mid-write),
///   * a key is absent (`per_class_cap` is the LAST line — a tail truncation
///     drops it and leaves valid YAML behind, exactly as it does in topics.yaml),
///   * the value is not a YAML float — and `bankroll_usd: "500"` is an ordinary
///     edit, not damage. See `num`.
///
/// `describe()` then printed a contented `bankroll $980 per_class 0.35`,
/// indistinguishable from a good load, because it was numerically identical to
/// one: the live file happens to hold exactly those two values, which is what
/// kept this latent.
///
/// ABSENCE is damage here, unlike in `topics_from_yaml`. The distinction is not
/// arbitrary: `topics.yaml` is gitignored and optional, and its absence NARROWS
/// the rule set (the per-rel, class, global and per-venue cash caps all still
/// apply). `exec.yaml` is tracked, so a correct checkout always has one, and its
/// absence removes the only ceiling there is — leaving a transcription of a
/// Python default in place of the file this module's header calls the one source
/// of truth.
///
/// A wrong working directory is NOT among the cases this sees, though it looks
/// like it should be: `load_quoters` runs first and its `Registry::load(...)
/// .expect("read registry")` dies several frames earlier on the same kind of
/// relative default. What reaches here is exec.yaml going missing on its own —
/// a `--exec-config` pointed at nothing, or the file deleted beside an intact
/// registry.
fn caps_from_yaml(path: &str) -> Caps {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) => return Caps::corrupt(format!("cannot read {path}: {e}")),
    };
    let doc = match serde_yaml::from_str::<serde_yaml::Value>(&text) {
        Ok(d) => d,
        Err(e) => return Caps::corrupt(format!("{path} does not parse: {e}")),
    };
    // An empty or truncated-to-nothing file parses as YAML null, on which
    // `get` is None — so it lands here rather than needing its own arm.
    let bankroll = if doc.get("capital_source").and_then(|v|v.as_str()) == Some("venue") {
        "0".to_string() // No static fallback in live-capital mode.
    } else {
        let Some(n) = num(doc.get("bankroll_usd")) else {
            return Caps::corrupt(format!("{path} has no usable `bankroll_usd`"));
        }; n
    };
    let Some(per_class) = num(doc.get("per_class_cap")) else {
        return Caps::corrupt(format!("{path} has no usable `per_class_cap`"));
    };
    Caps { bankroll, per_class, corrupt: None }
}

impl RiskView {
    /// `balances` are the `--balance` venue->cash pairs. The dry-run engine has
    /// no credentials, so they arrive on the command line; an armed run
    /// replaces them with the venues' own answer on its first poll (see the
    /// `balances` field and [`Self::set_live_balances`]).
    pub fn load(
        exec_yaml: &str,
        topics_yaml: &str,
        balances: Vec<(String, String)>,
        oracle_risk: HashMap<String, String>,
    ) -> RiskView {
        let c = caps_from_yaml(exec_yaml);
        let t = topics_from_yaml(topics_yaml);
        RiskView {
            bankroll: c.bankroll,
            venue_capital: Mutex::new(None),
            per_class_cap: c.per_class,
            topics: t.list,
            default_topic_budget: t.default_budget,
            default_only_below_util: t.default_gate,
            topics_corrupt: t.corrupt,
            caps_corrupt: c.corrupt,
            balances: Mutex::new(Cash::Declared(balances)),
            oracle_risk,
            exposure: Mutex::new(Exposure::default()),
            released: Mutex::new(HashSet::new()),
            reserved: Mutex::new(HashMap::new()),
            hedges_unread: Mutex::new(Vec::new()),
            directed: Mutex::new(HashMap::new()),
            checked: Mutex::new((0, 0)),
            naked_worst: Mutex::new(None),
        }
    }

    pub fn describe(&self) -> String {
        format!(
            "{} topics {} balances [{}]",
            match &self.caps_corrupt {
                Some(why) => format!("CAPITAL CAPS UNUSABLE (bankroll $0): {why},"),
                None => format!("bankroll ${} per_class {}", self.bankroll, self.per_class_cap),
            },
            match &self.topics_corrupt {
                Some(why) => format!("UNUSABLE (all budgets $0): {why}"),
                None => self.topics.len().to_string(),
            },
            self.spendable()
                .iter()
                .map(|(v, b)| format!("{v}=${b}"))
                .collect::<Vec<_>>()
                .join(" ")
        )
    }

    /// The cash the gate may spend right now, and NOTHING else: an expired
    /// figure yields no pairs at all, so `arb_core::risk`'s `lookup` reads $0
    /// for every venue and the existing `insufficient <venue> balance` refusal
    /// fires unchanged. There is deliberately no fall back to `--balance` from
    /// an expired reading, and no exemption for a seed that was never
    /// answered — see [`Cash`].
    fn spendable(&self) -> Vec<(String, String)> {
        match &*self.balances.lock().expect("balances") {
            Cash::Declared(pairs) => pairs.clone(),
            Cash::Seed { pairs, since } if since.elapsed() <= BALANCE_MAX_AGE => pairs.clone(),
            Cash::Live { pairs, at } if at.elapsed() <= BALANCE_MAX_AGE => pairs.clone(),
            Cash::Seed { .. } | Cash::Live { .. } => Vec::new(),
        }
    }

    /// A poll IS coming, so start ageing the `--balance` seed against its
    /// arrival. `main::spawn_balance_poll` calls this once, when it has the
    /// sinks that make polling possible; nothing else may, because nothing else
    /// can promise the reading.
    ///
    /// Only from [`Cash::Declared`]: this is a statement about what the process
    /// is going to do, not a way to un-age a live reading, and re-arming it
    /// over a `Live` would hand an expired figure a fresh three minutes.
    pub fn expect_live_balances(&self) {
        let mut g = self.balances.lock().expect("balances");
        if let Cash::Declared(pairs) = &*g {
            *g = Cash::Seed { pairs: pairs.clone(), since: Instant::now() };
        }
    }

    /// Armed production never spends startup declarations or uses deposit-based caps.
    pub fn expect_live_capital(&self) {
        self.expect_live_balances();
        *self.venue_capital.lock().expect("capital") = Some(None);
        if let Cash::Seed { pairs, .. } = &mut *self.balances.lock().expect("balances") { pairs.clear(); }
    }

    pub fn set_live_capital(&self, accounts: &[(String, arb_venue::gateway::capital::AccountCapital)]) -> Result<(),String> {
        if accounts.len()!=2 || !accounts.iter().any(|(v,_)|v=="kalshi") || !accounts.iter().any(|(v,_)|v=="polymarket_us") {
            return Err("both venue capital snapshots required".into());
        }
        let mut nav=0.;
        for (_,a) in accounts {
            let n=a.equity_usd.parse::<f64>().map_err(|_|"invalid venue equity")?;
            if !n.is_finite() || n<0. { return Err("invalid venue equity".into()); }
            let components=[&a.available_cash_usd,&a.reserved_cash_usd,&a.positions_value_usd];
            let mut sum=0.;
            for value in components {
                let value=value.parse::<f64>().map_err(|_|"invalid venue capital component")?;
                if !value.is_finite() || value<0. {return Err("invalid venue capital component".into());}
                sum+=value;
            }
            if (sum-n).abs()>0.000002 {return Err("venue equity does not equal cash plus positions".into());}
            nav+=n;
        }
        if !nav.is_finite() { return Err("invalid total equity".into()); }
        self.set_live_balances(accounts.iter().map(|(v,a)|(v.clone(),a.available_cash_usd.clone())).collect())?;
        *self.venue_capital.lock().expect("capital")=Some(Some(nav));
        Ok(())
    }

    pub fn set_cached_capital(&self, accounts: &[(String, arb_venue::gateway::capital::AccountCapital)], age_s:u64) -> Result<(),String> {
        if age_s>BALANCE_MAX_AGE.as_secs() {return Err("capital snapshot stale".into());}
        self.set_live_capital(accounts)?;
        if let Cash::Live {at,..}=&mut *self.balances.lock().expect("balances") {
            *at=Instant::now().checked_sub(Duration::from_secs(age_s)).ok_or("invalid snapshot age")?;
        }
        Ok(())
    }

    pub fn capital_policy(&self) -> serde_json::Value {
        serde_json::json!({"deployment_fraction":TARGET_DEPLOY,"deployment_cap_usd":self.global_cap_usd(),
            "per_relationship_contracts":PER_REL_CAP,"tail_fraction":TAIL_FRACTION,
            "topics":self.topics,"default_topic_budget":self.default_topic_budget})
    }

    /// Install what the venues just said. `main::spawn_balance_poll` is the
    /// only caller, and it calls this only with a reading for BOTH of them:
    /// writing one venue's figure alone would leave the other at $0 and close
    /// every basket, since `venue_costs` charges both legs.
    ///
    /// IT REFUSES A FIGURE THE FOLD COULD NOT READ BACK, and the `Err` is the
    /// point: these strings are venue-controlled — they are whatever
    /// `balance_dollars` and `buyingPower` held on the wire — and
    /// `arb_core::risk` parses them with an `.expect`, so installing an
    /// unparseable one panics the armed engine at the next quote, and
    /// installing "Infinity" (which parses) opens the gate all the way. See
    /// [`arb_core::risk::is_usable_balance`], which owns both facts. A reading
    /// that is not a usable decimal is a FAILED POLL, not a balance: nothing is
    /// installed, the previous figure keeps ageing, and the caller reports it
    /// like any other abandoned cycle.
    ///
    /// `num` above enforces the identical rule on the caps, and deliberately
    /// not with the identical code: it screens YAML an operator typed and can
    /// afford `f64`, having trimmed the whitespace that costs it. These strings
    /// are not typed by anyone and cannot be second-guessed, so this one asks
    /// libdecnumber itself — the parser that will actually read them — and the
    /// two answers differ at the edges in both directions ("1e400" is a finite
    /// decimal to one and an infinity to the other).
    pub fn set_live_balances(&self, pairs: Vec<(String, String)>) -> Result<(), String> {
        if let Some((v, b)) =
            pairs.iter().find(|(_, b)| !arb_core::risk::is_usable_balance(b))
        {
            return Err(format!("{v} answered {b:?}, which is not an amount of money"));
        }
        *self.balances.lock().expect("balances") = Cash::Live { pairs, at: Instant::now() };
        Ok(())
    }

    /// Seconds since the venues were last read; `-1` = never, which covers
    /// bench, the unarmed shadow, and an armed run before its first cycle
    /// returns. A distinct value rather than a large number, for
    /// `positions::age_s`'s reason: "no reading yet" and "a very old reading"
    /// call for different responses.
    pub fn balances_age_s(&self) -> i64 {
        match &*self.balances.lock().expect("balances") {
            Cash::Declared(_) | Cash::Seed { .. } => -1,
            Cash::Live { at, .. } => at.elapsed().as_secs() as i64,
        }
    }

    /// What the gate is spending against RIGHT NOW: `declared` (`--balance` on
    /// a run that will never poll), `seed` (`--balance` on a run whose poll has
    /// not answered yet), `live`, or `stale`.
    ///
    /// `stale` refuses every order, and without a gauge saying so that is
    /// indistinguishable from a quiet market — `describe()` prints once at
    /// startup and never again, so nothing else would ever report it.
    ///
    /// A SEED THAT EXPIRED REPORTS `stale` TOO, deliberately: it means the same
    /// thing to the operator — the gate is refusing because nothing has
    /// refreshed its figure — and folding it in keeps the alarm one word.
    /// [`Self::balances_age_s`] is what separates the two cases, and it is
    /// worth separating: `stale` with an age of `-1` is a poll that has NEVER
    /// once succeeded (credentials, geoblock, a URL that moved), while `stale`
    /// with a number is one that worked and then stopped.
    pub fn balances_source(&self) -> &'static str {
        match &*self.balances.lock().expect("balances") {
            Cash::Declared(_) => "declared",
            Cash::Seed { since, .. } if since.elapsed() <= BALANCE_MAX_AGE => "seed",
            Cash::Live { at, .. } if at.elapsed() <= BALANCE_MAX_AGE => "live",
            Cash::Seed { .. } | Cash::Live { .. } => "stale",
        }
    }

    /// What the gate is spending against, per venue, whatever the provenance.
    ///
    /// It was test-only until 2026-10-24, and it exists because its absence hid
    /// a live defect: with no way to read the pairs back, a mutation handing
    /// the SAME sink in for both venues — publishing Kalshi's cash under
    /// `polymarket_us`, which is the key the per-venue cash check is keyed on
    /// — survived the entire suite. The cycle-level labelling was pinned; the
    /// call site that fills the two slots was not.
    ///
    /// Its one production reader is `Engine::maker_exit_tick`, which feeds the
    /// smaller of the two venues' figures to `maker_exit::exit_discount_apr`
    /// so passive exits price off the cash the gate would spend. It does not
    /// apply the staleness haircut `spendable` does. Maker exits never consult
    /// the gate, so during a balance outage they price off the last reading;
    /// the only cash that moves while entries are refused is what those exits
    /// free, so the stale figure can only understate it, which errs toward
    /// the hurdle.
    pub fn balance_of(&self, venue: &str) -> Option<String> {
        let g = self.balances.lock().expect("balances");
        let pairs = match &*g {
            Cash::Declared(p) => p,
            Cash::Seed { pairs, .. } | Cash::Live { pairs, .. } => pairs,
        };
        pairs.iter().find(|(k, _)| k == venue).map(|(_, v)| v.clone())
    }

    /// A fill opened `qty` more contracts on this relationship — the exposure
    /// the NEXT check must see. Python: `risk.record_open(rel, filled)`.
    /// Takes the id/class rather than a `&Rel` so the engine can record from a
    /// fill without holding the quoter's relationship.
    pub fn record_open(&self, rel_id: &str, rtype: &str, qty: f64) {
        let mut e = self.exposure.lock().expect("exposure");
        *e.by_rel.entry(rel_id.to_string()).or_default() += qty;
        *e.by_class.entry(rtype.to_string()).or_default() += qty;
        let topic = topic_of(rel_id, &self.topics);
        *e.by_topic.entry(topic).or_default() += qty;
    }

    /// A fill CLOSED `qty` contracts this relationship's exposure was charged
    /// for — the exact mirror of [`Self::record_open`], for the one close that
    /// never reaches the ledger as an `unwound` record: an unhedged entry taken
    /// back on its own venue (the engine's sell-back), whose record is
    /// `realized` because it names no open basket to close.
    ///
    /// FLOORED AT ZERO per map, for [`Self::release_closed`]'s reason: negative
    /// exposure hands out headroom that does not exist.
    pub fn record_close(&self, rel_id: &str, rtype: &str, qty: f64) {
        let mut e = self.exposure.lock().expect("exposure");
        let topic = topic_of(rel_id, &self.topics);
        let drain = |slot: &mut f64| *slot = (*slot - qty).max(0.0);
        drain(e.by_rel.entry(rel_id.to_string()).or_default());
        drain(e.by_class.entry(rtype.to_string()).or_default());
        drain(e.by_topic.entry(topic).or_default());
    }

    /// Declare the closes already reflected in the seeded exposure, so
    /// [`Self::release_closed`] does not subtract them a second time.
    ///
    /// Called once, beside `main::seed_exposure_from_ledger`, with the SAME
    /// records that seed folded. See the `released` field.
    pub fn seed_released(&self, closed: &[(String, f64, f64)]) {
        let mut seen = self.released.lock().expect("released");
        for (rel, ts, _) in closed {
            seen.insert((rel.clone(), ts.to_bits()));
        }
    }

    /// Take every close the ledger records and this view has not yet applied
    /// back out of the exposure. Returns `(lots, contracts)` actually released.
    ///
    /// The mirror of [`Self::record_open`]: same three maps, same class
    /// fallback as the startup seed, opposite sign. Idempotent — a close is
    /// applied on the first poll that sees it and never again — so the caller
    /// may hand it the whole ledger every time, which is what makes it robust
    /// to a record appended by some other process between polls.
    ///
    /// FLOORED AT ZERO, per map. A close whose open record this view never
    /// booked would otherwise drive an entry negative, and negative exposure
    /// does not merely mis-report — it hands out headroom that does not exist,
    /// which is the one direction this must never fail in.
    pub fn release_closed(
        &self,
        closed: &[(String, f64, f64)],
        rel_meta: &HashMap<String, (String, String)>,
    ) -> (usize, f64) {
        let mut seen = self.released.lock().expect("released");
        let mut e = self.exposure.lock().expect("exposure");
        let (mut lots, mut total) = (0usize, 0.0);
        for (rel, ts, qty) in closed {
            if *qty <= 0.0 || !seen.insert((rel.clone(), ts.to_bits())) {
                continue;
            }
            // `seed_exposure_from_ledger`'s rule, exactly: an id the registry
            // cannot classify was booked under `unknown`, so it is released
            // from `unknown` too. Releasing it from anywhere else would leave
            // that class charged forever.
            let class = rel_meta.get(rel).map(|(_, k)| k.as_str()).unwrap_or("unknown");
            let topic = topic_of(rel, &self.topics);
            let drain = |slot: &mut f64| *slot = (*slot - qty).max(0.0);
            drain(e.by_rel.entry(rel.clone()).or_default());
            drain(e.by_class.entry(class.to_string()).or_default());
            drain(e.by_topic.entry(topic).or_default());
            lots += 1;
            total += qty;
        }
        (lots, total)
    }

    /// `qty` of the quote resting on this slot has FILLED, so it is no longer a
    /// reservation — the caller has just booked it as real exposure through
    /// `record_open`, and counting it in both places would refuse capital twice.
    ///
    /// The remainder stays reserved: a 5-lot that fills 3 is still resting 2.
    /// A slot with nothing left is dropped, and a slot that was never reserved
    /// (a take-take IOC, or a fill on an order this run inherited) is a no-op.
    pub fn check_ioc(&self, rel: &Rel, venue: Venue, qty: i64, oid: &str, side: BookSide) -> RiskVerdict {
        self.check(rel, venue, qty, Some((&format!("{IOC_SLOT}{oid}"), side)))
    }

    pub fn finish_ioc(&self, rel: &str, oid: &str, side: BookSide) {
        self.release(rel, &format!("{IOC_SLOT}{oid}"), side);
    }

    pub fn consume_ioc(&self, rel: &str, oid: &str, side: BookSide, qty: f64) {
        self.consume(rel, &format!("{IOC_SLOT}{oid}"), side, qty);
    }

    pub fn consume(&self, rel_id: &str, market_id: &str, side: BookSide, qty: f64) {
        let mut r = self.reserved.lock().expect("reserved");
        let key = (rel_id.to_string(), market_id.to_string(), side);
        if let Some((_, left, _, _)) = r.get_mut(&key) {
            *left -= qty;
            if *left <= 0.0 {
                r.remove(&key);
            }
        }
    }

    /// A fill just minted a hedge of `qty` on `venue`.
    pub fn charge_hedge(&self, venue: Venue, qty: f64) {
        self.hedges_unread.lock().expect("hedges_unread").push((Instant::now(), venue.as_str(), qty));
    }

    /// A balance reading that began at `started` has landed, so it shows what
    /// traded before then. A fill after that is not in it and stays charged.
    pub fn hedges_read(&self, started: Instant) {
        self.hedges_unread.lock().expect("hedges_unread").retain(|(at, ..)| *at >= started);
    }

    /// Contracts currently held against the caps by quotes that are resting and
    /// have not filled.
    ///
    /// In the stats line because a cap that refuses on invisible state cannot be
    /// debugged: `risk_rejected` rising with `risk_reserved` is the caps working,
    /// and `risk_reserved` that only ever rises is a reservation leak — the one
    /// failure of this mechanism that is worse than the bug it fixes.
    pub fn reserved_ct(&self) -> f64 {
        self.reserved.lock().expect("reserved").values().map(|(_, q, _, _)| q).sum()
    }

    /// Install the ledger's open baskets by direction for the per-event cap,
    /// replacing the previous reading. See the `directed` field.
    pub fn set_directed(&self, by_rel: HashMap<String, (f64, f64)>) {
        *self.directed.lock().expect("directed") = by_rel;
    }

    /// Open contracts on one relationship. The take-take concentration cap is
    /// measured against this, so it must see the SAME exposure the caps do —
    /// including what the startup ledger seed put there.
    ///
    /// Reservations are deliberately NOT included: this is the take-take
    /// CONCENTRATION cap, which asks how much of one relationship we are
    /// holding, not how much capital is committed. The capital question is the
    /// `check` below, and take-take asks that one too.
    pub fn open_ct(&self, rel_id: &str) -> f64 {
        self.exposure.lock().expect("exposure").by_rel.get(rel_id).copied().unwrap_or(0.0)
    }

    /// How much of the capital this engine may deploy IS deployed, in [0, 1] —
    /// the term the floating APR bar rides on (`Engine::apr_tick`, reported as
    /// `maker_apr_bar`). Port of `exec/main.py:_tt_refresh`:
    ///
    /// ```python
    /// cap  = risk.config.bankroll * risk.config.per_class_cap
    /// util = min(max(risk.exposure.total / cap if cap else 1.0, 0.0), 1.0)
    /// ```
    ///
    /// THE PYTHON IS A GLOBAL NUMERATOR OVER A PER-CLASS DENOMINATOR, and this
    /// no longer copies it. `risk.exposure.total` sums EVERY class; `bankroll *
    /// per_class_cap` is what ONE class may hold ($343). Their ratio is not a
    /// fraction of anything, and it is not bounded by 1 either — five classes
    /// may each fill their own budget. A book holding 200 contracts of
    /// `cross-venue-equivalent` and 143 of `exclusive`, with NEITHER class past
    /// two thirds of its own $343, read 1.000 FULL and pinned the hurdle at the
    /// 16%/yr ceiling.
    ///
    /// Live on 2026-07-31 the error was smaller and one-sided, because every
    /// open relationship happens to be `cross-venue-equivalent`: $322 read 0.94
    /// and charged 15.3%/yr, with $168 of the $490 this engine is allowed to
    /// deploy still unspent. Against that $490 it is 0.66, and 11.9%/yr.
    ///
    /// `bankroll * GLOBAL_CAP` is the denominator because it bounds the SAME
    /// quantity the numerator sums. `arb_core::risk`'s global check refuses
    /// when `sum(by_relationship) + notional > bankroll * global_cap`, so 1.0
    /// here means exactly "the next contract is refused" and 0.0 means an empty
    /// book. Nothing about the per-class cap is weakened: it is a separate,
    /// tighter check, measured per class against `by_class` — which is where a
    /// per-class question belongs and is not what this scalar can answer, since
    /// one bar is installed on every quoter regardless of class.
    ///
    /// NOT THE SAME NUMBER AS THE `util` IN AN `only_below_util` REFUSAL, from
    /// here on. `arb_core::risk::check_order` computes its own for the topic
    /// gate and still divides by the class cap — which is the denominator
    /// `config/topics.yaml` documents that field with, and which two of the
    /// Python-parity fixtures pin the printed value of. Repointing it is a
    /// change to what a config key MEANS, with a frozen generator behind the
    /// fixtures; it is not this change. At live exposure both readings sit
    /// above every configured 0.5 gate, so no gate changes hands on it today.
    ///
    /// Exposure is in CONTRACTS and the cap in dollars, which is the same
    /// ~$1-a-contract equivalence `RiskGate::check` is built on and `risk.rs`
    /// already divides by. A cap of zero reads as FULL, not empty: it is the
    /// direction that demands more of a new quote rather than less.
    ///
    /// RESERVATIONS ARE NOT COUNTED HERE. This is what the maker APR hurdle
    /// rides on (`Engine::apr_tick`), and floating that bar on capital that is
    /// only committed is a policy change, not a fix. The undischarged-hedge
    /// seed DOES move it, because that seed is a `record_open`.
    ///
    /// That exclusion matters MORE now, and the sentence this replaces said the
    /// opposite: it argued the seed had "no effect, since the live book already
    /// clamps this to 1.000", which was written at 346 open contracts against
    /// $343. Nothing clamps at $490 — the live book reads 0.59 — so every
    /// contract now moves the bar, and a book whose capital is committed to
    /// RESTING quotes rather than fills still reads as idle here.
    pub fn utilization(&self) -> f64 {
        // ONE read of the exposure map, feeding both terms. The cap depends on
        // the book (it is a fraction of NAV, and the book is part of NAV), so
        // taking the lock twice could straddle a fill and divide a post-fill
        // numerator by a pre-fill denominator.
        let total: f64 = self.exposure.lock().expect("exposure").by_rel.values().sum();
        let cap = self.cap_over_book(total);
        if cap <= 0.0 {
            return 1.0;
        }
        (total / cap).clamp(0.0, 1.0)
    }

    /// The dollar denominator [`Self::utilization`] divides by: bankroll times
    /// the GLOBAL cap — the same ceiling `arb_core::risk` bounds the same
    /// whole-book exposure sum against.
    ///
    /// Extracted so a caller can ask whether that denominator is REAL before
    /// trusting a number derived from it. `utilization` answers a cap of zero
    /// with `1.0` — full — which is the safe direction for an ENTRY (demand
    /// more of a new quote) and the unsafe one for an EXIT (charge the ceiling
    /// hurdle, so liquidate everything): see `crate::unwind`. One definition,
    /// because two would drift.
    ///
    /// A damaged `exec.yaml` is still degenerate here: `Caps::corrupt` forces
    /// the BANKROLL to "0", and every cap in this file is a fraction of it.
    pub fn global_cap_usd(&self) -> f64 {
        let book: f64 = self.exposure.lock().expect("exposure").by_rel.values().sum();
        self.cap_over_book(book)
    }

    /// [`Self::global_cap_usd`] with the book already summed, so a caller
    /// holding that number does not take the lock twice.
    ///
    /// MUST NOT be called with the `exposure` lock held — it is not reentrant.
    /// Today nothing does: `check` drops its guard before anything else runs,
    /// and `utilization` and `global_cap_usd` are the only internal callers.
    fn cap_over_book(&self, book: f64) -> f64 {
        if let Some(nav) = *self.venue_capital.lock().expect("capital") {
            return if self.caps_corrupt.is_some() { 0. } else { nav.unwrap_or(0.) * TARGET_DEPLOY.parse::<f64>().unwrap() };
        }
        let configured =
            self.bankroll.parse::<f64>().unwrap_or(0.0) * GLOBAL_CAP.parse::<f64>().unwrap_or(0.0);
        // A damaged `exec.yaml` forces the bankroll to $0 and must stay
        // degenerate; deriving a cap from live cash would quietly undo it.
        if self.caps_corrupt.is_some() {
            return configured;
        }
        match self.live_cash() {
            Some(cash) => {
                let target = TARGET_DEPLOY.parse::<f64>().unwrap_or(0.0);
                target * (cash + book)
            }
            None => configured,
        }
    }

    /// Spendable cash, but ONLY from a fresh reading the venues themselves
    /// gave us. `None` = fall back to the configured bankroll.
    ///
    /// `Cash::Declared` and `Cash::Seed` are excluded deliberately. Both are
    /// the `--balance` command line — a hand-typed constant that was
    /// $67.14 stale the last time anyone checked it (audit C13) — and a
    /// deployment ceiling derived from a number nobody measured is the thing
    /// this replaces, not a fallback for it. The dry-run shadow holds no
    /// credentials and so keeps the configured cap, which is what pins its
    /// decisions.
    ///
    /// STALENESS FALLS BACK UP, NOT DOWN, and that asymmetry is the point.
    /// An expired reading returns `None` and the cap reverts to the configured
    /// $490 rather than shrinking toward the book. Entry is already
    /// fail-closed on staleness by a different lever — `spendable` yields no
    /// pairs, so every venue reads $0 cash and `check` refuses — and routing
    /// staleness through the CAP as well would hit the exit side, where a
    /// shrunken cap pins `utilization` at 1.0, charges the ceiling hurdle and
    /// tells `crate::unwind` to liquidate the book. Fail-closed for entry is
    /// fail-OPEN for exit; that file says so, and this is where it would bite.
    fn live_cash(&self) -> Option<f64> {
        match &*self.balances.lock().expect("balances") {
            Cash::Live { pairs, at } if at.elapsed() <= BALANCE_MAX_AGE => {
                Some(pairs.iter().filter_map(|(_, b)| b.parse::<f64>().ok()).sum())
            }
            _ => None,
        }
    }

    pub fn stats(&self) -> (u64, u64) {
        *self.checked.lock().expect("checked")
    }

    /// The hedge loop's reading of what the naked legs could lose, in dollars.
    pub fn set_naked_worst(&self, usd: f64) {
        *self.naked_worst.lock().expect("naked_worst") = Some(usd);
    }

    /// (worst case, limit) in dollars, for the stats line; `None` until the
    /// hedge loop has published a reading. The limit is taken off the same
    /// bankroll `check` uses.
    pub fn naked_gauge(&self) -> Option<(f64, f64)> {
        let w = (*self.naked_worst.lock().expect("naked_worst"))?;
        let book: f64 = self.exposure.lock().expect("exposure").by_rel.values().sum();
        let nav = self.config_over_book(book).bankroll.parse::<f64>().unwrap_or(0.0);
        Some((w, nav * NAKED_LIMIT))
    }

    /// The bankroll every fractional cap here is a fraction of, in dollars.
    pub fn bankroll_usd(&self) -> f64 {
        let book: f64 = self.exposure.lock().expect("exposure").by_rel.values().sum();
        self.config_over_book(book).bankroll.parse::<f64>().unwrap_or(0.0)
    }

    /// The per-event cap in dollars, for the stats line.
    pub fn event_cap_usd(&self) -> f64 {
        let book: f64 = self.exposure.lock().expect("exposure").by_rel.values().sum();
        self.config_over_book(book).bankroll.parse::<f64>().unwrap_or(0.0) * PER_EVENT_LOSS
    }

    /// The caps `arb_core::risk` actually gates on, over a book of `book`
    /// contracts.
    ///
    /// THE CEILING HAS TO REACH THE GATE, and for one release it did not.
    /// [`Self::global_cap_usd`] went NAV-derived while this method went on
    /// handing `arb_core::risk` the hand-typed strings, so the HURDLE floated
    /// on live NAV ($874) while the REFUSAL still fired at $490 — visible live
    /// as `class cap: 481+25 > 490.0` against a hurdle of 9.97%/yr. One
    /// definition of the ceiling, used by both, or they drift.
    ///
    /// `per_class_cap` MOVES WITH the global fraction, and that preserves the
    /// operator's intent rather than overriding it: `config/exec.yaml` sets it
    /// to 0.50 *because* that equals `GLOBAL_CAP`, so that "the class dimension
    /// stops being a separate constraint". Leaving it at 0.50 while the global
    /// fraction went to [`TARGET_DEPLOY`] would re-introduce exactly the
    /// separate constraint that file deliberately removed — class would bind
    /// first, at 0.50 x NAV.
    ///
    /// `per_rel_cap` does NOT move. It is an absolute 300 contracts, not a
    /// fraction of anything, and it is the concentration limit that should not
    /// grow just because the account did.
    fn config_over_book(&self, book: f64) -> ConfigIn {
        // A damaged `exec.yaml` keeps its $0 bankroll: `live_cash` must not
        // quietly undo the degenerate caps `Caps::corrupt` forces.
        let live = if self.caps_corrupt.is_some() { None } else { self.live_cash() };
        let (mut bankroll, mut per_class, mut global) = match live {
            Some(cash) => (
                format!("{:.6}", cash + book),
                TARGET_DEPLOY.to_string(),
                TARGET_DEPLOY.to_string(),
            ),
            None => (
                self.bankroll.clone(),
                self.per_class_cap.clone(),
                GLOBAL_CAP.to_string(),
            ),
        };
        if let Some(nav) = *self.venue_capital.lock().expect("capital") {
            bankroll=format!("{:.6}",if self.caps_corrupt.is_some() {0.} else {nav.unwrap_or(0.)});
            per_class=TARGET_DEPLOY.into(); global=TARGET_DEPLOY.into();
        }
        ConfigIn {
            bankroll,
            tail_fraction: TAIL_FRACTION.into(),
            per_rel_cap: Some(PER_REL_CAP.into()),
            per_class_cap: per_class,
            global_cap: global,
            overflow_min_apr: OVERFLOW_MIN_APR.into(),
            overflow_frac: OVERFLOW_FRAC.into(),
            default_topic_budget: self.default_topic_budget.clone(),
            default_only_below_util: self.default_only_below_util.clone(),
            topics: self
                .topics
                .iter()
                .map(|(f, b, u)| TopicIn {
                    family: f.clone(),
                    budget_usd: b.clone(),
                    only_below_util: u.clone(),
                })
                .collect(),
        }
    }
}

/// Same longest-family-match rule as `arb_core::risk::topic_of`, which is
/// private to that module.
fn topic_of(rel_id: &str, topics: &[(String, String, Option<String>)]) -> String {
    let hay = format!("-{rel_id}-");
    let mut best = "";
    for (family, _, _) in topics {
        if hay.contains(&format!("-{family}-")) && family.len() > best.len() {
            best = family;
        }
    }
    if best.is_empty() { "other".to_string() } else { best.to_string() }
}

/// Every venue whose cash a basket on `rel` would spend, charged the full
/// `notional` each.
///
/// The gate used to carry ONE entry — the leg being quoted — so the hedge leg's
/// venue was never cash-checked. Fund PM-US, starve Kalshi, and take-take opens
/// leg 1 and then cannot buy the hedge at ANY price, because the constraint is
/// cash and not price: a permanent naked short with no price-driven escape
/// (audit C13a).
///
/// Each venue is charged the whole notional rather than its share of the ~$1.00
/// basket, because the gate is handed a size and no prices. Over-reserving
/// refuses a basket we could just afford; under-reserving opens one we cannot
/// hedge. Two legs on the SAME venue are charged once, not twice — the two legs
/// of a basket cost ~$1.00 between them, not $1.00 each.
///
/// EXPECTED SIDE EFFECT, not a regression: `config/registry.yaml` has 14
/// `kalshi+polymarket` and 24 `polymarket+polymarket` relationships whose leg
/// sits on the geoblocked NON-US `polymarket`, which no `--balance` names. All
/// 38 now close with `insufficient polymarket balance`. That is correct — there
/// is no order path on that venue to hedge with, so a basket that needs one
/// cannot be opened — but it will look like 38 relationships suddenly stopped
/// quoting. They were never hedgeable.
fn venue_costs(rel: &Rel, quoted: Venue, notional: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    // The quoted leg first, so its reason reads first in a multi-venue refusal.
    for v in std::iter::once(quoted).chain(rel.legs.iter().map(|l| l.venue)) {
        let name = v.as_str().to_string();
        if !out.iter().any(|(k, _)| *k == name) {
            out.push((name, notional.to_string()));
        }
    }
    out
}

impl RiskView {
    /// What [`RiskGate::check`] would decide, and the basket a fill would open.
    /// A pure read: nothing is reserved and nothing is counted.
    fn assess(
        &self,
        rel: &Rel,
        venue: Venue,
        notional: i64,
        rests_on: Option<(&str, BookSide)>,
    ) -> (RiskVerdict, Option<Direction>) {
        let n = notional.to_string();
        let e = self.exposure.lock().expect("exposure");
        let mut by_rel = e.by_rel.clone();
        let mut by_class = e.by_class.clone();
        let mut by_topic = e.by_topic.clone();
        drop(e);
        // NAV's book term is what is actually OPEN. Reservations are capital
        // COMMITTED, not deployed, so folding them in would shrink the ceiling
        // every time a quote rests — `utilization` excludes them for the same
        // reason. Taken before the fold below, which mutates `by_rel`.
        let book: f64 = by_rel.values().sum();
        // The event's relationships, filled half first: `by_rel` holds only
        // fills until the reservation fold below. A ledger reading that claims
        // more than is open is ignored for that relationship, which counts it
        // in both branches as before.
        let event = event_of(&rel.id);
        let mut tails: HashMap<String, Tail> = HashMap::new();
        {
            let directed = self.directed.lock().expect("directed");
            for (r, &filled) in by_rel.iter().filter(|(r, _)| event_of(r) == event) {
                let t = tails.entry(r.clone()).or_default();
                match directed.get(r) {
                    Some(&(s, i)) if s + i <= filled + 1e-9 => {
                        (t.standard, t.inverse, t.either) = (s, i, filled - s - i);
                    }
                    _ => t.either = filled,
                }
            }
        }
        // Capital committed by quotes that are RESTING, which the class and
        // global caps and the hedge venue's cash count up to
        // [`RESTING_BURST_CT`] each, and an in-flight IOC, which they count in
        // full. Without this the gate is a pure read and every resting quote in
        // the process spends the same capital — see the module header.
        //
        // This slot's own reservation is skipped, because a reprice on it
        // REPLACES that quote: charging the amend for the order it is about to
        // cancel would refuse repricing exactly when the book is fullest, which
        // is when a stale quote is most dangerous.
        let mine = rests_on.map(|(m, s)| (rel.id.clone(), m.to_string(), s));
        let mut hedge_cash: HashMap<&'static str, f64> = HashMap::new();
        for (_, venue, qty) in self.hedges_unread.lock().expect("hedges_unread").iter() {
            *hedge_cash.entry(venue).or_default() += qty;
        }
        {
            let mut resting = 0.0;
            let mut resting_class: HashMap<&'static str, f64> = HashMap::new();
            let mut resting_hedge: HashMap<&'static str, f64> = HashMap::new();
            let r = self.reserved.lock().expect("reserved");
            for (slot, (class, qty, dir, hedge)) in r.iter() {
                if Some(slot) == mine.as_ref() {
                    continue;
                }
                if !slot.1.starts_with(IOC_SLOT) {
                    resting += qty;
                    *resting_class.entry(class).or_default() += qty;
                    if let Some(h) = hedge {
                        *resting_hedge.entry(h.as_str()).or_default() += qty;
                    }
                    continue;
                }
                *by_class.entry((*class).to_string()).or_default() += qty;
                if let Some(h) = hedge {
                    *hedge_cash.entry(h.as_str()).or_default() += qty;
                }
                if event_of(&slot.0) == event {
                    tails.entry(slot.0.clone()).or_default().rest(*dir, *qty);
                }
                *by_rel.entry(slot.0.clone()).or_default() += qty;
                *by_topic.entry(topic_of(&slot.0, &self.topics)).or_default() += qty;
            }
            if resting > 0.0 {
                *by_rel.entry(RESTING_QUOTES.to_string()).or_default() += resting.min(RESTING_BURST_CT);
            }
            for (class, qty) in resting_class {
                *by_class.entry(class.to_string()).or_default() += qty.min(RESTING_BURST_CT);
            }
            for (venue, qty) in resting_hedge {
                *hedge_cash.entry(venue).or_default() += qty.min(RESTING_BURST_CT);
            }
        }
        let mut costs = venue_costs(rel, venue, &n);
        for (name, cost) in &mut costs {
            if let Some(held) = hedge_cash.get(name.as_str()) {
                *cost = (notional as f64 + held).to_string();
            }
        }
        let pairs = |m: &HashMap<String, f64>| -> Vec<(String, String)> {
            m.iter().map(|(k, v)| (k.clone(), v.to_string())).collect()
        };
        let inp = Input {
            config: self.config_over_book(book),
            rel: RelIn {
                id: rel.id.clone(),
                rtype: rel.rtype.as_str().to_string(),
                // Unknown oracle_risk is treated as HIGH (0.25x cap), not low:
                // a relationship we cannot classify is not one to size up.
                oracle_risk: self
                    .oracle_risk
                    .get(&rel.id)
                    .cloned()
                    .unwrap_or_else(|| "high".to_string()),
            },
            exposure: ExposureIn {
                by_relationship: pairs(&by_rel),
                by_class: pairs(&by_class),
                by_topic: pairs(&by_topic),
            },
            balances: self.spendable(),
            notional: n.clone(),
            venue_costs: costs,
            // The maker path passes no APR, so the great-opportunity overflow
            // never applies to a resting quote (quoter.py:302 — only the
            // take-take path supplies one).
            opportunity_apr: None,
            weakest_fwd_apr: None,
            // KILL is handled by the engine's own deadline, which cancels
            // everything rather than merely refusing new orders.
            kill: false,
        };
        let mut d = check_order(&inp);
        // The two tail limits, over what is filled, as the topic budget reads:
        // this order's own clip counts, and a sibling's resting quote does not.
        let nav = inp.config.bankroll.parse::<f64>().unwrap_or(0.0);
        let dir = direction_of(rel, venue, rests_on.map(|(_, s)| s));
        let tail_before: f64 = tails.values().map(Tail::worst).sum();
        let this = tails.get(&rel.id).copied().unwrap_or_default();
        let others = tail_before - this.worst();
        let mut grown = this;
        grown.rest(dir, notional as f64);
        let tail_after = others + grown.worst();
        let event_cap = nav * PER_EVENT_LOSS;
        // Over the cap is refused only when it GROWS the tail: a quote on the
        // branch that is not the worst one costs the event nothing.
        if tail_after > event_cap + 1e-9 && tail_after > tail_before + 1e-9 {
            let nets = if (tail_after - tail_before - notional as f64).abs() > 1e-9 {
                format!(" nets to {tail_after:.2}")
            } else {
                String::new()
            };
            d.reasons.push(format!(
                "per-event loss cap [{event}]: {tail_before:.2}+{notional}{nets} > {event_cap:.2}"
            ));
        }
        if let Some(worst) = *self.naked_worst.lock().expect("naked_worst") {
            let cap = nav * NAKED_LIMIT;
            if worst > cap {
                d.reasons.push(format!(
                    "book-wide naked limit: worst case ${worst:.2} > ${cap:.2} — no new \
                     entries until a naked leg is hedged or sold back"
                ));
            }
        }
        d.allowed = d.reasons.is_empty();
        // Contracts, floored: the gate counts a prediction-market basket as
        // ~$1, and a fractional contract is not orderable. Floor rather than
        // round so the resize can never ask for more room than the topic has.
        //
        // The event's room as well, whichever is tighter, so a clip the event
        // cap refuses is re-priced at what the event will still take, exactly
        // like one the topic budget refuses.
        //
        // And the relationship's own tail cap, for the same reason: a clip
        // larger than what is left under it was refused whole, so the last
        // clip's worth of every relationship's cap could never be used.
        //
        // The room is what this order's branch can grow before the event's
        // tail passes the cap, or passes where it already stands if that is
        // higher.
        let (s, i) = this.branches();
        let grows = match dir {
            Some(Direction::Standard) => s,
            Some(Direction::Inverse) => i,
            None => s.max(i),
        };
        let event_room = (event_cap.max(tail_before) - others - grows).floor().max(0.0) as i64;
        let rel_room = d.max_notional.parse::<f64>().map_or(0, |h| h.floor().max(0.0) as i64);
        let topic_headroom = Some(
            d.topic_headroom
                .as_deref()
                .and_then(|h| h.parse::<f64>().ok())
                .map_or(event_room, |h| (h.floor().max(0.0) as i64).min(event_room))
                .min(rel_room),
        );
        (RiskVerdict { allowed: d.allowed, reasons: d.reasons, topic_headroom }, dir)
    }
}

impl RiskGate for RiskView {
    /// Gates OPENING risk only.
    ///
    /// INVARIANT: never consult this for a HEDGE. Refusing a hedge leaves the
    /// first leg naked, which is strictly worse than being a little over
    /// budget — the cap exists to bound how much we open, and the hedge is what
    /// makes what we already opened safe. The engine's hedge path consults risk
    /// nowhere (`grep -n 'risk' engine.rs`: stats, `record_open`, `open_ct`, and
    /// this check on the take-take ENTRY), and it must stay that way. Gating
    /// both legs' cash here is what keeps that honest: the hedge's venue is
    /// proven fundable BEFORE the entry that obliges us to hedge.
    fn check(
        &self,
        rel: &Rel,
        venue: Venue,
        notional: i64,
        rests_on: Option<(&str, BookSide)>,
    ) -> RiskVerdict {
        let (verdict, dir) = self.assess(rel, venue, notional, rests_on);
        // RESERVE. The quoter rests the order the instant this returns allowed
        // — there is no branch between them — so this is the moment the capital
        // is committed, and it stays committed until the quote fills or comes
        // off. An amend overwrites its own slot rather than adding to it.
        if verdict.allowed {
            if let Some((market, side)) = rests_on {
                let hedge = rel.legs.iter().map(|l| l.venue).find(|v| *v != venue);
                self.reserved.lock().expect("reserved").insert(
                    (rel.id.clone(), market.to_string(), side),
                    (rel.rtype.as_str(), notional as f64, dir, hedge),
                );
            }
        }
        let mut c = self.checked.lock().expect("checked");
        if verdict.allowed {
            c.0 += 1;
        } else {
            c.1 += 1;
        }
        verdict
    }

    fn admits(
        &self,
        rel: &Rel,
        venue: Venue,
        notional: i64,
        rests_on: (&str, BookSide),
    ) -> bool {
        self.assess(rel, venue, notional, Some(rests_on)).0.allowed
    }

    fn release(&self, rel_id: &str, market_id: &str, side: BookSide) {
        self.reserved
            .lock()
            .expect("reserved")
            .remove(&(rel_id.to_string(), market_id.to_string(), side));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arb_core::scan::{RelLeg, RelType};

    fn rel(id: &str) -> Rel {
        Rel {
            id: id.into(),
            rtype: RelType::CrossVenueEquivalent,
            tranche: "head".into(),
            legs: vec![
                RelLeg { venue: Venue::Kalshi, market_id: "K".into() },
                RelLeg { venue: Venue::PolymarketUs, market_id: "P".into() },
            ],
        }
    }

    fn view(balances: Vec<(&str, &str)>, oracle: &str) -> RiskView {
        view_with_topics("/nonexistent/topics.yaml", balances, oracle)
    }

    /// Both venues funded — the shape the unit file actually passes
    /// (`--balance kalshi=340.09 --balance polymarket_us=349.42`). A basket
    /// spends on both legs, so a one-venue view is a REFUSAL fixture now.
    fn funded(oracle: &str) -> RiskView {
        view(vec![("kalshi", "1000"), ("polymarket_us", "1000")], oracle)
    }

    /// `funded` on a bankroll whose per-event cap ($600) sits above the
    /// per-relationship cap, for fixtures that must be refused by the
    /// per-relationship cap and nothing else.
    fn funded_deep(oracle: &str) -> RiskView {
        view_with_configs(
            &deep_exec(),
            "/nonexistent/topics.yaml",
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            oracle,
        )
    }

    fn view_with_topics(topics: &str, balances: Vec<(&str, &str)>, oracle: &str) -> RiskView {
        view_with_configs(&valid_exec(), topics, balances, oracle)
    }

    fn view_with_configs(
        exec: &str,
        topics: &str,
        balances: Vec<(&str, &str)>,
        oracle: &str,
    ) -> RiskView {
        let mut o = HashMap::new();
        o.insert("r1".to_string(), oracle.to_string());
        RiskView::load(
            exec,
            topics,
            balances.into_iter().map(|(a, b)| (a.to_string(), b.to_string())).collect(),
            o,
        )
    }

    fn write_cfg(tag: &str, name: &str, body: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir()
            .join(format!("arb-risk-test-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let p = d.join(name);
        std::fs::write(&p, body).unwrap();
        p
    }

    fn write_topics(tag: &str, body: &str) -> std::path::PathBuf {
        write_cfg(tag, "topics.yaml", body)
    }

    fn write_exec(tag: &str, body: &str) -> std::path::PathBuf {
        write_cfg(tag, "exec.yaml", body)
    }

    /// A valid `exec.yaml` for the fixtures that are not ABOUT exec.yaml: an
    /// absent one is damage now, so every view needs a real file. Holds what the
    /// live `config/exec.yaml` holds, which is what the old fallback assumed.
    fn valid_exec() -> String {
        static P: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();
        P.get_or_init(|| write_exec("exec-ok", "bankroll_usd: 980\nper_class_cap: 0.35\n"))
            .to_string_lossy()
            .into_owned()
    }

    /// For fixtures pinned to the per-relationship cap or a topic budget.
    /// `valid_exec`'s $980 puts the per-event cap at $147, under the $300
    /// per-relationship cap, so any fixture that loads one relationship past
    /// 142 contracts is refused by the event cap first and tests the wrong
    /// cap. $2,000 moves the event cap to $300. The per-relationship cap is
    /// absolute, so it does not move.
    fn wide_exec() -> String {
        static P: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();
        P.get_or_init(|| write_exec("exec-wide", "bankroll_usd: 2000\nper_class_cap: 0.35\n"))
            .to_string_lossy()
            .into_owned()
    }

    /// $4,000: the per-event cap is $600, above the 300-contract
    /// per-relationship cap. See [`funded_deep`].
    fn deep_exec() -> String {
        static P: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();
        P.get_or_init(|| write_exec("exec-deep", "bankroll_usd: 4000\nper_class_cap: 0.35\n"))
            .to_string_lossy()
            .into_owned()
    }

    /// FAIL-CLOSED: an unconfigured venue balance reads as $0 cash, so the
    /// order is refused rather than waved through. Getting this backwards would
    /// let a misconfigured engine trade with imaginary capital.
    #[test]
    fn no_balance_configured_refuses_every_order() {
        let v = view(vec![], "low");
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(!d.allowed);
        assert!(d.reasons.iter().any(|r| r.contains("insufficient kalshi balance")), "{:?}", d.reasons);
    }

    #[test]
    fn a_funded_venue_within_caps_is_allowed() {
        let v = funded("low");
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(d.allowed, "{:?}", d.reasons);
    }

    /// Backdate whatever figure the view is holding, since nothing else can
    /// make one age inside a test. Reaches into the private field rather than
    /// adding a production setter that only tests would ever call.
    ///
    /// A `Declared` has nothing to backdate, and that is the whole distinction
    /// [`Cash`] draws: a run nobody is polling holds a declaration, not a
    /// reading, and no clock runs against it.
    fn age_the_reading(v: &RiskView, by: Duration) {
        let mut g = v.balances.lock().expect("balances");
        let then = Instant::now().checked_sub(by).expect("monotonic");
        *g = match &*g {
            Cash::Live { pairs, .. } => Cash::Live { pairs: pairs.clone(), at: then },
            Cash::Seed { pairs, .. } => Cash::Seed { pairs: pairs.clone(), since: then },
            Cash::Declared(_) => panic!("a declaration has no age to move"),
        };
    }

    /// The C13 defect itself: `--balance` is hand-typed and never decremented,
    /// so a venue whose cash we have actually spent still looks funded. What
    /// the venue says must WIN over what the command line declared, or the
    /// poll is decoration.
    #[test]
    fn what_the_venue_says_beats_what_the_command_line_declared() {
        let v = funded("low"); // --balance says both venues hold $1000
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        v.set_live_balances(vec![
            ("kalshi".into(), "0.42".into()),
            ("polymarket_us".into(), "1000".into()),
        ])
        .expect("a usable reading");
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(!d.allowed, "the declared figure must not outvote the venue");
        assert!(
            d.reasons.iter().any(|r| r.contains("insufficient kalshi balance")),
            "{:?}",
            d.reasons
        );
    }

    /// ...and the other direction, which is the one that spends money: a live
    /// reading that CLEARS a venue the command line under-declared must be
    /// believed too. Without this, "live wins" could be satisfied by a gate
    /// that merely refuses more often.
    #[test]
    fn a_live_reading_can_fund_a_venue_the_command_line_starved() {
        let v = view(vec![("kalshi", "0"), ("polymarket_us", "0")], "low");
        assert!(!v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        v.set_live_balances(vec![
            ("kalshi".into(), "1000".into()),
            ("polymarket_us".into(), "1000".into()),
        ])
        .expect("a usable reading");
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(d.allowed, "{:?}", d.reasons);
    }

    /// FAIL-CLOSED ON AGE, and specifically NOT back to `--balance`. A reading
    /// nothing is refreshing is not a balance, and the tempting fallback
    /// re-arms the C13 constant the instant the endpoint flaps — silently, and
    /// for as long as it stays down.
    ///
    /// WHAT THAT COSTS IS NOT "ENTRIES". An earlier draft of this doc said an
    /// expired reading "costs entries and can never strand a leg", and
    /// [`BALANCE_MAX_AGE`] already retracts that sentence — but it was written
    /// twice in the same commit and this was the copy that survived. The half
    /// that stands: `check` gates OPENING only, so no leg is ever stranded
    /// half-hedged by this. The half that does not: a refusal that PERSISTS
    /// also de-quotes. `arb_core::quoter` sets `refused_since` on a (leg, side)
    /// that wants to move its price under refusal, and at `CAP_REFUSAL_PULL_S`
    /// of continuous refusal it drops the quote from `resting` and emits a
    /// cancel, which an armed engine turns into a real venue command. So an
    /// expiry that outlives that window takes the book progressively FLAT, and
    /// the next entry fill takes it flat at once (`Quoter::pull_refused`).
    /// That is the argument the bound is chosen against, and it belongs
    /// wherever the cost is described — not only at the constant.
    #[test]
    fn a_live_reading_that_has_aged_out_refuses_rather_than_falling_back() {
        let v = funded("low"); // --balance would allow this order
        v.set_live_balances(vec![
            ("kalshi".into(), "1000".into()),
            ("polymarket_us".into(), "1000".into()),
        ])
        .expect("a usable reading");
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        age_the_reading(&v, BALANCE_MAX_AGE + Duration::from_secs(1));
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(!d.allowed, "a reading nobody is refreshing must not authorise spending");
        assert!(
            d.reasons.iter().any(|r| r.contains("insufficient kalshi balance")),
            "{:?}",
            d.reasons
        );
    }

    /// A reading inside the bound is still spent against — the gate must not
    /// flap on one missed cycle, which is an ordinary 503 or a spent token
    /// bucket rather than an endpoint that is down.
    #[test]
    fn a_reading_from_two_cycles_ago_is_still_good_enough_to_spend() {
        let v = view(vec![], "low"); // nothing declared: only the poll can fund it
        v.set_live_balances(vec![
            ("kalshi".into(), "1000".into()),
            ("polymarket_us".into(), "1000".into()),
        ])
        .expect("a usable reading");
        age_the_reading(&v, BALANCE_MAX_AGE - Duration::from_secs(1));
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
    }

    /// THE FAIL-CLOSED GUARANTEE HAS TO EXIST BEFORE THE FIRST SUCCESSFUL
    /// POLL, TOO. An armed run that expects a reading and never gets one — bad
    /// credentials, a moved URL, a venue that geoblocks us — used to sit on the
    /// hand-typed `--balance` constant for as long as it stayed up, spending
    /// against a number that never moved. That is the C13 defect itself, and
    /// "the poll is wired up" is not a fix for it if the poll never lands.
    #[test]
    fn an_armed_run_whose_poll_never_answers_stops_spending_the_declaration() {
        let v = funded("low"); // --balance says both venues hold $1000
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        v.expect_live_balances();
        assert!(
            v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed,
            "the seed still covers the first round trip"
        );
        age_the_reading(&v, BALANCE_MAX_AGE + Duration::from_secs(1));
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(!d.allowed, "a promised reading that never came must not keep the seed alive");
        assert!(
            d.reasons.iter().any(|r| r.contains("insufficient kalshi balance")),
            "{:?}",
            d.reasons
        );
    }

    /// ...AND DO NOT OVERCORRECT. Bench, replay and the unarmed shadow hold no
    /// credentials: they are unpollable, not broken, and their `--balance` is a
    /// declaration an operator typed knowing it was one. Nothing ages it —
    /// there is no reading it is waiting for — and the only thing that can
    /// start it ageing is the poll announcing that one is coming.
    #[test]
    fn a_declaration_ages_only_once_a_poll_has_promised_to_replace_it() {
        let v = funded("low");
        assert_eq!(v.balances_source(), "declared");
        assert!(
            matches!(&*v.balances.lock().expect("balances"), Cash::Declared(_)),
            "an unpollable run holds a declaration, which has no clock to run out"
        );
        v.expect_live_balances();
        assert_eq!(v.balances_source(), "seed");

        // ...and that promise is about the FUTURE, not a way to un-age the
        // past: re-arming over a reading that has expired must not hand it
        // three fresh minutes by falling back to the command line.
        v.set_live_balances(vec![("kalshi".into(), "1000".into())]).expect("usable");
        age_the_reading(&v, BALANCE_MAX_AGE + Duration::from_secs(1));
        v.expect_live_balances();
        assert_eq!(v.balances_source(), "stale");
    }

    /// A READING THAT IS NOT A NUMBER IS A FAILED POLL. These strings are
    /// venue-controlled, and `arb_core::risk` parses them with an `.expect`, so
    /// installing this body would not refuse an order — it would PANIC the
    /// armed engine at the very next quote. Nothing is installed, the previous
    /// figure goes on ageing, and the caller reports the cycle abandoned.
    #[test]
    fn a_reading_that_is_not_a_number_is_a_failed_poll_and_not_a_balance() {
        let v = funded("low");
        v.expect_live_balances();
        let e = v
            .set_live_balances(vec![
                ("kalshi".into(), "320.4300".into()),
                ("polymarket_us".into(), "<html>502 Bad Gateway</html>".into()),
            ])
            .expect_err("a gateway error page is not an amount of money");
        assert!(e.contains("polymarket_us"), "{e}");
        assert_eq!(v.balances_source(), "seed", "nothing was installed");
        assert_eq!(v.balances_age_s(), -1, "and no reading was recorded");
        // The check that would have panicked.
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
    }

    /// The same rule, in the direction that spends money rather than crashing.
    /// "Infinity" PARSES — decNumber accepts it — so it never reaches the panic
    /// above; it reaches the cash comparison and wins it, and a gate whose only
    /// job is to refuse when the money runs out is opened all the way by an
    /// eight-byte body. It must not be installed either.
    #[test]
    fn an_unbounded_reading_never_becomes_unbounded_spending() {
        let v = view(vec![], "low"); // nothing declared: only a reading can fund it
        assert!(v
            .set_live_balances(vec![
                ("kalshi".into(), "Infinity".into()),
                ("polymarket_us".into(), "Infinity".into()),
            ])
            .is_err());
        assert!(
            !v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed,
            "an infinite balance must never have authorised anything"
        );
    }

    /// The gauges the stats JSON publishes. A gate that has silently closed
    /// because its readings expired is indistinguishable from a quiet market,
    /// and `describe()` prints once at startup and never again — so these two
    /// are the only way an operator can tell the difference.
    ///
    /// Read together they say more than either alone: `stale` with an age of
    /// `-1` is a poll that has never once succeeded, `stale` with a number is
    /// one that worked and then stopped.
    #[test]
    fn the_gauges_say_which_number_the_gate_is_spending_against() {
        let v = funded("low");
        assert_eq!(v.balances_source(), "declared");
        assert_eq!(v.balances_age_s(), -1, "never polled is not an old poll");
        v.expect_live_balances();
        assert_eq!(v.balances_source(), "seed", "a poll is expected and has not landed");
        assert_eq!(v.balances_age_s(), -1);
        age_the_reading(&v, BALANCE_MAX_AGE + Duration::from_secs(30));
        assert_eq!(v.balances_source(), "stale", "a poll that has never once answered");
        assert_eq!(v.balances_age_s(), -1, "and still no reading to be old");
        v.set_live_balances(vec![("kalshi".into(), "1000".into())]).expect("usable");
        assert_eq!(v.balances_source(), "live");
        assert_eq!(v.balances_age_s(), 0);
        age_the_reading(&v, BALANCE_MAX_AGE + Duration::from_secs(30));
        assert_eq!(v.balances_source(), "stale");
        assert_eq!(v.balances_age_s(), BALANCE_MAX_AGE.as_secs() as i64 + 30);
    }

    /// C13a. Quoting Kalshi obliges us to hedge on PM-US, so PM-US's cash is
    /// part of the decision. Before this, only the quoted leg was checked: the
    /// order rested, filled, and the hedge could not be bought at any price
    /// because the constraint was cash — a permanent naked short.
    #[test]
    fn the_hedge_legs_venue_is_cash_gated_too() {
        let v = view(vec![("kalshi", "340")], "low"); // PM-US starved
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(!d.allowed, "a basket we cannot hedge must not be opened");
        assert!(
            d.reasons.iter().any(|r| r.contains("insufficient polymarket_us balance")),
            "{:?}",
            d.reasons
        );
    }

    /// ...and symmetrically, since take-take enters on PM-US and hedges on
    /// Kalshi. This is the exact failure the audit describes: fund PM-US,
    /// starve Kalshi.
    #[test]
    fn a_take_take_entry_is_refused_when_the_kalshi_hedge_is_unfunded() {
        let v = view(vec![("polymarket_us", "349")], "low");
        let d = v.check(&rel("r1"), Venue::PolymarketUs, 5, None);
        assert!(!d.allowed, "leg 1 must not fire without cash for leg 2");
        assert!(
            d.reasons.iter().any(|r| r.contains("insufficient kalshi balance")),
            "{:?}",
            d.reasons
        );
    }

    /// Cash is still checked per VENUE — funding one is not funding both — and
    /// the quoted leg is still charged. Both directions refuse on one balance.
    #[test]
    fn cash_is_checked_on_every_venue_the_basket_spends_on() {
        let v = view(vec![("kalshi", "340")], "low");
        assert!(!v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        assert!(!v.check(&rel("r1"), Venue::PolymarketUs, 5, None).allowed);
        let both = funded("low");
        assert!(both.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        assert!(both.check(&rel("r1"), Venue::PolymarketUs, 5, None).allowed);
    }

    /// Two legs on ONE venue cost ~$1.00 between them, not $1.00 each, so the
    /// venue is charged once. Charging twice would be a second, invented cap.
    #[test]
    fn one_venue_carrying_both_legs_is_charged_once() {
        let mut r = rel("r1");
        r.legs[1].venue = Venue::Kalshi;
        let costs = venue_costs(&r, Venue::Kalshi, "5");
        assert_eq!(costs, vec![("kalshi".to_string(), "5".to_string())]);
    }

    /// The quoted venue is charged even if it is somehow not among the legs —
    /// it is the venue whose cash the order spends.
    #[test]
    fn the_quoted_venue_is_always_charged() {
        let mut r = rel("r1");
        r.legs.clear();
        assert_eq!(
            venue_costs(&r, Venue::Kalshi, "5"),
            vec![("kalshi".to_string(), "5".to_string())]
        );
    }

    /// Exposure accumulates across fills and eventually closes the per-rel cap
    /// ($300 at oracle_risk=low). This is the whole point of the engine owning
    /// one view: per-quoter copies would each spend the same headroom.
    #[test]
    fn accumulated_exposure_eventually_refuses() {
        let v = funded_deep("low");
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        v.record_open("r1", "cross-venue-equivalent", 300.0);
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(!d.allowed, "300 open against a 300 cap leaves no headroom");
        assert!(d.reasons.iter().any(|r| r.contains("per-relationship")), "{:?}", d.reasons);
    }

    /// oracle_risk scales the per-rel cap (low 1.0, medium 0.5, high 0.25), so
    /// a high-risk name refuses far sooner on the same exposure.
    #[test]
    fn oracle_risk_scales_the_cap() {
        for (oracle, open, want_allowed) in
            // caps: low 300, medium 150, high 75; a clip of 5 needs that much headroom
            [("low", 200.0, true), ("medium", 200.0, false), ("high", 72.0, false)]
        {
            let v = funded_deep(oracle);
            v.record_open("r1", "cross-venue-equivalent", open);
            assert_eq!(
                v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed,
                want_allowed,
                "oracle_risk={oracle} open={open}"
            );
        }
    }

    /// An unknown relationship is treated as HIGH oracle risk, not low: a name
    /// we cannot classify is not one to size up.
    #[test]
    fn an_unclassified_relationship_gets_the_tightest_cap() {
        let v = funded("low");
        v.record_open("unknown-rel", "cross-venue-equivalent", 70.0);
        let d = v.check(&rel("unknown-rel"), Venue::Kalshi, 10, None);
        assert!(!d.allowed, "unknown => high risk => 0.25x cap: {:?}", d.reasons);
    }

    /// A sell-back closes what `record_open` charged, so the headroom comes
    /// back in-session — and a close larger than what is open floors at zero
    /// rather than handing out headroom no position backs.
    #[test]
    fn a_close_gives_back_the_headroom_and_floors_at_zero() {
        let v = funded_deep("low");
        v.record_open("r1", "cross-venue-equivalent", 300.0);
        assert!(!v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        v.record_close("r1", "cross-venue-equivalent", 300.0);
        assert_eq!(v.open_ct("r1"), 0.0);
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed, "the cap is free again");
        v.record_close("r1", "cross-venue-equivalent", 40.0);
        assert_eq!(v.open_ct("r1"), 0.0, "never negative");
        v.record_open("r1", "cross-venue-equivalent", 300.0);
        assert!(!v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed, "no phantom headroom");
    }

    #[test]
    fn allowed_and_rejected_are_counted_for_the_stats_line() {
        let v = funded("low");
        v.check(&rel("r1"), Venue::Kalshi, 5, None);
        v.record_open("r1", "cross-venue-equivalent", 300.0); // fills the per-rel cap
        v.check(&rel("r1"), Venue::Kalshi, 5, None); // => refused
        assert_eq!(v.stats(), (1, 1));
    }

    // ---- committed-but-unfilled capital: the cap bounded the order entry
    //      RATE, not the money ----
    //
    // Every test above this line hands `rests_on: None`, which is the gate as a
    // pure read — the take-take path's shape, and what the whole gate used to
    // be. The maker path passes a slot, because a quote that RESTS commits
    // capital from the moment it is allowed.

    /// **N QUOTES CANNOT EACH SPEND THE SAME HEADROOM.**
    ///
    /// The class cap is $343 (980 x 0.35) and 335 contracts are already open,
    /// so there is room for exactly ONE clip of 5. `check` was a pure read, so
    /// the first quote passed at 335+5, rested — and the second saw the same
    /// 335, as did the third, and every (leg, side) of every quoting
    /// relationship. All of them were live at the venue simultaneously, so one
    /// wide move filled a cap's worth of orders through a cap that had refused
    /// nothing.
    #[test]
    fn a_second_quote_cannot_spend_the_headroom_the_first_is_holding() {
        let v = funded("low");
        v.record_open("already-open", "cross-venue-equivalent", 335.0);
        let first = v.check(&rel("r1"), Venue::Kalshi, 5, Some(("K", BookSide::Bid)));
        assert!(first.allowed, "{:?}", first.reasons);
        assert_eq!(v.reserved_ct(), 5.0, "an allowed quote holds its clip");

        let second = v.check(&rel("r2"), Venue::Kalshi, 5, Some(("K", BookSide::Bid)));
        assert!(!second.allowed, "335 open + 5 RESTING + 5 > 343: {:?}", second.reasons);
        assert!(
            second.reasons.iter().any(|r| r.contains("class cap")),
            "{:?}",
            second.reasons
        );
        assert_eq!(v.reserved_ct(), 5.0, "and a refusal reserves nothing");
    }

    /// The per-relationship tail cap reads fills, so the four (leg, side) quotes
    /// of one relationship all rest, and it binds once contracts have filled.
    ///
    /// Clip 40 against the $300 cap.
    #[test]
    fn the_per_rel_cap_reads_fills_so_all_four_sides_rest() {
        let v = funded_deep("low");
        let r = rel("r1");
        for (market, side) in [
            ("K", BookSide::Bid),
            ("K", BookSide::Ask),
            ("P", BookSide::Bid),
            ("P", BookSide::Ask),
        ] {
            let d = v.check(&r, Venue::Kalshi, 40, Some((market, side)));
            assert!(d.allowed, "{market}/{}: {:?}", side.as_str(), d.reasons);
        }
        assert_eq!(v.reserved_ct(), 160.0);

        v.record_open("r1", "cross-venue-equivalent", 270.0);
        let d = v.check(&r, Venue::Kalshi, 40, Some(("K", BookSide::Bid)));
        assert!(!d.allowed, "270 filled + 40 > 300: {:?}", d.reasons);
        assert!(d.reasons.iter().any(|r| r.contains("per-relationship")), "{:?}", d.reasons);
    }

    /// RELEASE ON CANCEL — the path the quoter drives. A cap that never gives
    /// capital back ratchets shut and silently stops all trading, which is
    /// worse than the overshoot the reservation exists to stop.
    #[test]
    fn a_released_slot_gives_its_capital_back() {
        let v = funded("low");
        v.record_open("already-open", "cross-venue-equivalent", 335.0); // $343 class cap
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, Some(("K", BookSide::Bid))).allowed);
        assert!(
            !v.check(&rel("r1"), Venue::Kalshi, 5, Some(("P", BookSide::Bid))).allowed,
            "the first quote is holding the last of the headroom"
        );

        v.release("r1", "K", BookSide::Bid);
        assert_eq!(v.reserved_ct(), 0.0);
        assert!(
            v.check(&rel("r1"), Venue::Kalshi, 5, Some(("P", BookSide::Bid))).allowed,
            "the headroom must come back when the quote does not"
        );
    }

    /// RELEASE ON REPRICE. An amend replaces the quote on its own slot, so the
    /// cap must not be asked for both. Charging it twice would refuse repricing
    /// exactly when the book is fullest — which is when a stale resting quote is
    /// most dangerous — and would leak a reservation per reprice besides.
    #[test]
    fn repricing_is_not_charged_for_the_quote_it_replaces() {
        let v = funded("low");
        v.record_open("already-open", "cross-venue-equivalent", 335.0); // $343 class cap
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, Some(("K", BookSide::Bid))).allowed);

        let amend = v.check(&rel("r1"), Venue::Kalshi, 5, Some(("K", BookSide::Bid)));
        assert!(amend.allowed, "an amend replaces its own quote: {:?}", amend.reasons);
        assert_eq!(v.reserved_ct(), 5.0, "and does not stack a second reservation");

        // ...while a DIFFERENT slot is a genuinely second quote.
        assert!(!v.check(&rel("r1"), Venue::Kalshi, 5, Some(("K", BookSide::Ask))).allowed);
    }

    /// RELEASE ON FILL. Filled contracts stop being capital merely COMMITTED
    /// and become real exposure, so `consume` gives up exactly what filled —
    /// counting it in both places would refuse the same dollars twice, and
    /// releasing the whole slot would free the part still resting.
    #[test]
    fn a_fill_moves_capital_from_reserved_to_open_and_only_once() {
        let v = funded("low");
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, Some(("K", BookSide::Bid))).allowed);
        assert_eq!(v.reserved_ct(), 5.0);

        // 3 of 5 fill: 3 are open, 2 are still resting.
        v.record_open("r1", "cross-venue-equivalent", 3.0);
        v.consume("r1", "K", BookSide::Bid, 3.0);
        assert_eq!((v.open_ct("r1"), v.reserved_ct()), (3.0, 2.0));

        // ...and then the rest. Nothing is double counted at either step.
        v.record_open("r1", "cross-venue-equivalent", 2.0);
        v.consume("r1", "K", BookSide::Bid, 2.0);
        assert_eq!((v.open_ct("r1"), v.reserved_ct()), (5.0, 0.0));
    }

    /// A slot holding nothing is released harmlessly, and that is load-bearing
    /// rather than defensive: a fully filled quote's slot is already empty when
    /// `Quoter::on_fill` drops the quote and releases it, so this is the
    /// ordinary sequence, not an edge.
    #[test]
    fn releasing_a_slot_that_holds_nothing_is_harmless() {
        let v = funded("low");
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, Some(("K", BookSide::Bid))).allowed);
        v.consume("r1", "K", BookSide::Bid, 5.0);
        assert_eq!(v.reserved_ct(), 0.0);
        v.release("r1", "K", BookSide::Bid);
        v.release("r1", "never-quoted", BookSide::Ask);
        assert_eq!(v.reserved_ct(), 0.0);
    }

    /// A REFUSED check reserves nothing. The quoter consults the gate on every
    /// book event, so a refusal that reserved would ratchet a full cap shut in
    /// seconds and never reopen it.
    #[test]
    fn a_refused_check_reserves_nothing_so_a_full_cap_does_not_ratchet() {
        let v = funded("low");
        v.record_open("r1", "cross-venue-equivalent", 300.0); // per-rel cap, exactly
        for _ in 0..10 {
            assert!(!v.check(&rel("r1"), Venue::Kalshi, 5, Some(("K", BookSide::Bid))).allowed);
        }
        assert_eq!(v.reserved_ct(), 0.0);
    }

    #[test]
    fn in_flight_iocs_cannot_share_headroom_and_terminal_release_preserves_makers() {
        let v = funded("low");
        v.record_open("already-open", "cross-venue-equivalent", 330.0);
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, Some(("K", BookSide::Bid))).allowed);
        assert!(v.check_ioc(&rel("r1"), Venue::Kalshi, 5, "t1", BookSide::Bid).allowed);
        assert!(!v.check_ioc(&rel("r2"), Venue::Kalshi, 5, "t2", BookSide::Bid).allowed);
        assert_eq!(v.reserved_ct(), 10.0);
        v.record_open("r1", "cross-venue-equivalent", 2.0);
        v.consume_ioc("r1", "t1", BookSide::Bid, 2.0);
        assert_eq!(v.reserved_ct(), 8.0);
        v.finish_ioc("r1", "t1", BookSide::Bid);
        v.finish_ioc("r1", "t1", BookSide::Bid); // duplicate terminal report
        assert_eq!(v.reserved_ct(), 5.0, "the maker reservation is separate");
        assert!(v.check_ioc(&rel("r2"), Venue::Kalshi, 5, "t2", BookSide::Bid).allowed);
    }


    // ---- the capital-scarcity signal: a whole-book numerator needs a
    //      whole-book denominator ----
    //
    // `utilization()` is what `crate::apr_bar` turns into the maker hurdle
    // installed on every quoter and reported as `maker_apr_bar`. It summed
    // EVERY class and divided by what ONE class may hold.

    /// **FIVE CLASSES CAN EACH FILL THEIR OWN BUDGET, SO THEIR SUM IS NOT A
    /// FRACTION OF ONE OF THEM.**
    ///
    /// The pure form of the defect, and the one that does not need a bad
    /// config to show up: two classes, neither past two thirds of its own $343,
    /// and the old denominator called the book 1.000 FULL and charged the
    /// 16%/yr ceiling. `by_class` is maintained for exactly this reason and was
    /// not consulted.
    #[test]
    fn a_book_spread_across_classes_is_not_full_because_two_classes_sum_past_one() {
        let v = funded("low");
        v.record_open("a", "cross-venue-equivalent", 200.0);
        v.record_open("b", "exclusive", 143.0);

        // 343 of the $490 this engine may deploy: 70%, not 100%.
        assert!(
            (v.utilization() - 343.0 / 490.0).abs() < 1e-9,
            "343 across two classes: {}",
            v.utilization()
        );
        assert!(
            crate::apr_bar(v.utilization()) < crate::APR_CEIL - 3.0,
            "a book with $147 unspent must not be charged the ceiling: {}",
            crate::apr_bar(v.utilization())
        );
        // ...and the per-class cap is untouched by that reading: it is still
        // checked per class, and it still has room here.
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
    }

    /// **THE LIVE 2026-07-31 BOOK IS NOT 94% OF ANYTHING.**
    ///
    /// `[risk] seeded 289 open contracts across 10 relationships`, plus the one
    /// undischarged hedge leg seeded after it — and every one of them is
    /// `cross-venue-equivalent`, so the live book is a single class and the old
    /// reading was wrong in SIZE rather than in kind. It divided 290 by that
    /// class's $343 and reported 0.845, charging 14.15%/yr, while $200 of the
    /// $490 this engine may deploy sat unspent. Against $490: 0.592, 11.10%/yr.
    ///
    /// The earlier snapshot of the same day, $322, is the second row: 0.939 and
    /// 15.27%/yr became 0.657 and 11.89%/yr.
    #[test]
    fn the_live_2026_07_31_book_reads_against_the_capital_it_may_deploy() {
        for (open, want_util, want_bar) in [(290.0, 0.5918, 11.102), (322.0, 0.6571, 11.886)] {
            let v = funded("low");
            assert_eq!(v.global_cap_usd(), 490.0, "$980 x GLOBAL_CAP 0.50");
            // The two biggest live relationships, then the rest in one lump —
            // the seed line prints only the top five.
            v.record_open("xvus-time-poty-26-zohranmamdani", "cross-venue-equivalent", 97.0);
            v.record_open("xvus-france-pres-27-brunoretailleau", "cross-venue-equivalent", 84.0);
            v.record_open("the-smaller-eight", "cross-venue-equivalent", open - 181.0);

            let util = v.utilization();
            assert!((util - want_util).abs() < 0.001, "{open} open reads {util}");
            let bar = crate::apr_bar(util);
            assert!((bar - want_bar).abs() < 0.01, "{open} open charges {bar}%/yr");
            assert!(
                util < open / 343.0,
                "the class budget is not the denominator any more: {util}"
            );
        }
    }

    /// **1.0 MEANS "THE NEXT CONTRACT IS REFUSED", AND THAT IS WHY THIS IS THE
    /// DENOMINATOR.**
    ///
    /// `arb_core::risk`'s global check refuses when
    /// `sum(by_relationship) + notional > bankroll * global_cap` — the same sum
    /// this divides, against the same ceiling — so the two agree at the edge.
    /// Under the class budget they could not: at 489 contracts the old reading
    /// was already clamped to 1.000 with $147 still admissible.
    #[test]
    fn utilization_reads_full_exactly_when_the_global_cap_has_no_headroom() {
        let v = funded("low");
        v.record_open("a", "cross-venue-equivalent", 200.0);
        v.record_open("b", "exclusive", 200.0);
        v.record_open("c", "implies", 89.0); // 489 of $490, no class near $343
        assert!(v.utilization() < 1.0, "a dollar of headroom is not a full book");
        assert!(
            v.check(&rel("r1"), Venue::Kalshi, 1, None).allowed,
            "and the cap agrees there is a dollar left"
        );

        v.record_open("c", "implies", 1.0); // 490 of $490
        assert_eq!(v.utilization(), 1.0);
        let d = v.check(&rel("r1"), Venue::Kalshi, 1, None);
        assert!(!d.allowed, "the cap agrees there is not");
        assert!(d.reasons.iter().any(|r| r.contains("global cap")), "{:?}", d.reasons);
    }

    /// **A CAP THAT DID NOT LOAD READS AS FULL, NEVER AS EMPTY.**
    ///
    /// Preserved across the denominator change, and the direction is the whole
    /// point: empty means "quote everything at the 4%/yr floor" on a config
    /// nobody can trust. `Caps::corrupt` forces the BANKROLL to "0" and every
    /// cap in this file is a fraction of it, so the global one is degenerate
    /// for the same four failures the class one was.
    #[test]
    fn a_cap_that_did_not_load_reads_as_full_not_empty() {
        let cases = [
            ("missing", None),
            ("unparseable", Some("bankroll_usd: 980\nper_class_cap: [0.35\n")),
            ("tail-cut", Some("bankroll_usd: 980\n")),
            ("zero-bankroll", Some("bankroll_usd: 0\nper_class_cap: 0.35\n")),
        ];
        for (tag, body) in cases {
            let p = match body {
                Some(b) => write_exec(&format!("util-{tag}"), b).to_string_lossy().into_owned(),
                None => "/nonexistent/exec.yaml".to_string(),
            };
            let v = view_with_configs(
                &p,
                "/nonexistent/topics.yaml",
                vec![("kalshi", "1000"), ("polymarket_us", "1000")],
                "low",
            );
            assert_eq!(v.global_cap_usd(), 0.0, "{tag}");
            // On an EMPTY book, which would otherwise be the 0.0 end of the
            // clamp — the fail-closed answer has to beat the arithmetic.
            assert_eq!(v.utilization(), 1.0, "{tag}: a $0 cap is not an empty book");
            assert_eq!(crate::apr_bar(v.utilization()), crate::APR_CEIL, "{tag}");
            if body.is_some() {
                let _ = std::fs::remove_dir_all(std::path::Path::new(&p).parent().unwrap());
            }
        }
    }

    /// Both ends of the clamp. An over-cap book asks the ceiling and no more —
    /// `apr_bar` clamps too, but a utilization above 1 would still be a lie in
    /// every gauge that prints it.
    #[test]
    fn utilization_clamps_at_both_ends() {
        let v = funded("low");
        assert_eq!(v.utilization(), 0.0, "an empty book is empty");

        for (i, class) in
            ["cross-venue-equivalent", "exclusive", "implies", "date-ladder", "partition"]
                .iter()
                .enumerate()
        {
            v.record_open(&format!("r{i}"), class, 100.0);
        }
        assert_eq!(v.utilization(), 1.0, "500 of $490 is 1.0, not 1.02");
        v.record_open("runaway", "exclusive", 10_000.0);
        assert_eq!(v.utilization(), 1.0, "and it stays there");
    }

    // ---- C11: config/topics.yaml must not widen a cap when it breaks ----

    /// A file that EXISTS but does not parse is damage, and damage must not read
    /// as "no budgets configured". The old code returned empty on a parse error,
    /// which deleted every per-topic budget AND the low-utilisation gate — and
    /// the file is gitignored, so nothing could restore it.
    #[test]
    fn a_corrupt_topics_file_does_not_grant_unlimited_budget() {
        let p = write_topics("corrupt", "topics: [ {family: nobel-peace-26, budget_usd: 80 }\n");
        let v = view_with_topics(
            p.to_str().unwrap(),
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(!d.allowed, "a damaged cap file must refuse, not wave through");
        assert!(d.reasons.iter().any(|r| r.contains("topic budget")), "{:?}", d.reasons);
        assert!(v.describe().contains("UNUSABLE"), "and say so: {}", v.describe());
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// The likeliest damage of all, and the one the first version of this fix
    /// let through: the live file ends with its two `default_*` keys, so a
    /// truncation at the tail leaves a VALID shorter `topics:` list and drops
    /// them. `default_topic_budget: None` makes `arb_core::risk` skip the topic
    /// check outright, uncapping the `other` catch-all and deleting the util
    /// gate — while the surviving named families still look configured.
    #[test]
    fn a_tail_truncated_topics_file_still_fails_closed() {
        // Intact: france is capped at $60, and 40 open leaves no room for 25.
        let intact = write_topics(
            "intact-tail",
            "topics:\n  - {family: france-pres-27, budget_usd: 60}\n\
             default_topic_budget: 30\ndefault_only_below_util: 0.5\n",
        );
        let v = view_with_topics(
            intact.to_str().unwrap(),
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        let r = rel("xvus-france-pres-27-djt");
        v.record_open("xvus-france-pres-27-djt", "cross-venue-equivalent", 40.0);
        assert!(!v.check(&r, Venue::Kalshi, 25, None).allowed, "40+25 > 60");

        // Same file, cut after the last topic: the list still parses.
        let cut = write_topics(
            "cut-tail",
            "topics:\n  - {family: france-pres-27, budget_usd: 60}\n",
        );
        let v = view_with_topics(
            cut.to_str().unwrap(),
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        v.record_open("xvus-france-pres-27-djt", "cross-venue-equivalent", 40.0);
        let d = v.check(&r, Venue::Kalshi, 25, None);
        assert!(!d.allowed, "a dropped default must not widen the cap: {:?}", d.reasons);
        assert!(v.describe().contains("default_topic_budget"), "{}", v.describe());
        // and the catch-all `other` — where everything unlisted lands — too
        assert!(!v.check(&rel("xvus-unlisted-thing"), Venue::Kalshi, 5, None).allowed);
        let _ = std::fs::remove_dir_all(intact.parent().unwrap());
        let _ = std::fs::remove_dir_all(cut.parent().unwrap());
    }

    /// An empty (or truncated-to-nothing) file parses as valid YAML null, so
    /// "it parsed" is not "it is intact".
    #[test]
    fn an_empty_topics_file_is_treated_as_damage() {
        let p = write_topics("empty", "");
        let v = view_with_topics(
            p.to_str().unwrap(),
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        assert!(!v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// A named family with an unusable budget used to be skipped, which left
    /// that family — the one somebody took the trouble to name — uncapped.
    #[test]
    fn a_topic_entry_without_a_budget_is_damage_not_a_deleted_cap() {
        let p = write_topics(
            "nobudget",
            "topics:\n  - {family: nobel-peace-26, budget_usd: 80}\n  \
             - {family: france-pres-27, only_below_util: 0.5}\ndefault_topic_budget: 30\n",
        );
        let v = view_with_topics(
            p.to_str().unwrap(),
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        assert!(v.describe().contains("france-pres-27"), "{}", v.describe());
        assert!(!v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// ABSENT is a configuration, not damage: no per-topic budgets, and the
    /// per-rel/class/global/cash caps all still apply. The engine must stay
    /// startable and tradable in that shape — the whole test suite above runs
    /// in it.
    #[test]
    fn an_absent_topics_file_is_a_legitimate_no_budget_config() {
        let v = funded("low");
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        assert!(!v.describe().contains("UNUSABLE"), "{}", v.describe());
    }

    /// The happy path still caps: the real file's shape, and a family over its
    /// budget is refused while one under it is not.
    #[test]
    fn a_valid_topics_file_still_applies_its_budgets() {
        let p = write_topics(
            "valid",
            "topics:\n  - {family: nobel-peace-26, budget_usd: 80}\n  \
             - {family: france-pres-27, budget_usd: 60, only_below_util: 0.5}\n\
             default_topic_budget: 30\ndefault_only_below_util: 0.5\n",
        );
        let v = view_with_topics(
            p.to_str().unwrap(),
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        assert!(v.describe().contains("topics 2"), "{}", v.describe());
        let r = rel("xvus-nobel-peace-26-djt");
        assert!(v.check(&r, Venue::Kalshi, 5, None).allowed);
        v.record_open("xvus-nobel-peace-26-djt", "cross-venue-equivalent", 80.0);
        let d = v.check(&r, Venue::Kalshi, 5, None);
        assert!(!d.allowed, "80 open against an $80 family budget: {:?}", d.reasons);
        assert!(
            d.reasons.iter().any(|r| r.contains("topic budget [nobel-peace-26]")),
            "{:?}",
            d.reasons
        );
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    // ---- config/exec.yaml must not widen a cap when it breaks either ----

    /// Every way of losing the exec caps lands here: no order passes, and the
    /// startup line does not read like a good load. Each of the four used to
    /// leave the compiled-in `980` / `0.35` — numerically identical to the live
    /// file, so nothing downstream could tell.
    fn assert_caps_failed_closed(exec: &std::path::Path) {
        let v = view_with_configs(
            exec.to_str().unwrap(),
            "/nonexistent/topics.yaml",
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(!d.allowed, "a cap that did not load must refuse: {:?}", d.reasons);
        assert!(d.reasons.iter().any(|r| r.contains("class cap")), "{:?}", d.reasons);
        let desc = v.describe();
        assert!(desc.contains("CAPITAL CAPS UNUSABLE"), "and say so: {desc}");
        assert!(!desc.contains("bankroll $980"), "the permissive default: {desc}");
        assert!(!desc.contains("per_class 0.35"), "the permissive default: {desc}");
    }

    /// Mode 1: exists, cannot be read. A DIRECTORY at the path gives EISDIR for
    /// any uid, where `chmod 000` is still readable as root.
    #[test]
    fn an_unreadable_exec_file_does_not_leave_the_permissive_default() {
        let d = std::env::temp_dir()
            .join(format!("arb-risk-test-{}-exec-unreadable", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        assert_caps_failed_closed(&d);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// ...and the wrong working directory is the same failure with a friendlier
    /// cause. `exec.yaml` is TRACKED, so a correct checkout always has one:
    /// absent is damage here, unlike the gitignored topics.yaml.
    #[test]
    fn an_absent_exec_file_is_damage_not_a_default() {
        assert_caps_failed_closed(std::path::Path::new("/nonexistent/exec.yaml"));
    }

    /// Mode 2: caught mid-write. The file is five lines long, so the window is
    /// small but the whole file is inside it.
    #[test]
    fn an_unparseable_exec_file_does_not_leave_the_permissive_default() {
        let p = write_exec("exec-unparseable", "bankroll_usd: 980\nper_class_cap: [0.35\n");
        assert_caps_failed_closed(&p);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// Mode 3: the tail truncation, which still parses. `per_class_cap` is the
    /// LAST line of the live file — exactly the shape that already defeated the
    /// first version of the topics fix.
    #[test]
    fn an_exec_file_missing_per_class_cap_does_not_keep_the_old_one() {
        let p = write_exec("exec-tail-cut", "bankroll_usd: 500\n");
        assert_caps_failed_closed(&p);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// Mode 4, which needs no damage at all: `bankroll_usd: "500"` is an
    /// ordinary edit. The topic loader has always taken it; the exec loader
    /// dropped it on the floor and kept 980. Both spellings must now mean the
    /// same cap — which is the point of the shared `num`.
    #[test]
    fn a_quoted_number_is_the_same_cap_as_an_unquoted_one() {
        for (i, body) in [
            "bankroll_usd: 500\nper_class_cap: 0.35\n",
            "bankroll_usd: \"500\"\nper_class_cap: \"0.35\"\n",
        ]
        .iter()
        .enumerate()
        {
            let p = write_exec(&format!("exec-num-{i}"), body);
            let v = view_with_configs(
                p.to_str().unwrap(),
                "/nonexistent/topics.yaml",
                vec![("kalshi", "1000"), ("polymarket_us", "1000")],
                "low",
            );
            assert!(v.describe().contains("bankroll $500 per_class 0.35"), "{}", v.describe());
            // 500 * 0.35 = 175, so 170 open in the class leaves no room for 10.
            // The silently-kept 980 default would have allowed it: 343.
            v.record_open("other-rel", "cross-venue-equivalent", 170.0);
            let d = v.check(&rel("r1"), Venue::Kalshi, 10, None);
            assert!(!d.allowed, "the cap must be the file's: {:?}", d.reasons);
            assert!(
                d.reasons.iter().any(|r| r.contains("class cap") && r.contains("175")),
                "{:?}",
                d.reasons
            );
            let _ = std::fs::remove_dir_all(p.parent().unwrap());
        }
    }

    /// A value that is not a FINITE number is not a number in either loader.
    /// `none` reaches `arb_core::risk` as a decimal string and is parsed there
    /// under an `expect`, so accepting it would panic the gate mid-run; `.inf`
    /// and `nan` are worse, because libdecnumber accepts them — an infinite cap
    /// is no cap, and NaN refuses everything by accident rather than by design.
    #[test]
    fn a_value_that_is_not_a_finite_number_is_damage_not_a_cap() {
        for (i, v) in ["none", ".inf", "\"nan\"", "\"1e400\""].iter().enumerate() {
            let p = write_exec(
                &format!("exec-notanumber-{i}"),
                &format!("bankroll_usd: {v}\nper_class_cap: 0.35\n"),
            );
            assert_caps_failed_closed(&p);
            let _ = std::fs::remove_dir_all(p.parent().unwrap());
        }
    }

    /// `num` must TRIM what it returns, not merely what it validates: `"500 "`
    /// is a decimal to `f64::from_str` but not to libdecnumber, whose
    /// numeric-string syntax admits no surrounding whitespace — and the value is
    /// carried there as a string, under an `expect`.
    #[test]
    fn a_padded_number_is_trimmed_before_the_decimal_parser_sees_it() {
        let p = write_exec("exec-padded", "bankroll_usd: \"500 \"\nper_class_cap: \" 0.35\"\n");
        let v = view_with_configs(
            p.to_str().unwrap(),
            "/nonexistent/topics.yaml",
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        assert!(v.describe().contains("bankroll $500 per_class 0.35"), "{}", v.describe());
        // The check itself is the assertion: an untrimmed "500 " panics here.
        v.record_open("other-rel", "cross-venue-equivalent", 170.0);
        let d = v.check(&rel("r1"), Venue::Kalshi, 10, None);
        assert!(d.reasons.iter().any(|r| r.contains("class cap") && r.contains("175")), "{:?}", d.reasons);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    // ---- and `only_below_util`, where None is not damage but DELETION ----

    /// The gate is a RESTRICTION, so an unreadable one must not read as "this
    /// family has no gate": `arb_core::risk` applies it under `if let Some(..)`,
    /// and a None there deletes the utilisation check outright. `50%` is the
    /// typo the field's own units invite — it is documented as a fraction — and
    /// the live config/topics.yaml gates france-pres-27 exactly this way.
    #[test]
    fn an_unusable_only_below_util_is_damage_not_a_deleted_gate() {
        let p = write_topics(
            "gate-typo",
            "topics:\n  - {family: france-pres-27, budget_usd: 60, only_below_util: 50%}\n\
             default_topic_budget: 30\ndefault_only_below_util: 0.5\n",
        );
        let v = view_with_topics(
            p.to_str().unwrap(),
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        assert!(v.describe().contains("only_below_util"), "{}", v.describe());
        assert!(!v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// Same for the catch-all's gate, which covers every family that does not
    /// set one — including `other`, where everything unlisted lands.
    #[test]
    fn an_unusable_default_only_below_util_is_damage_too() {
        let p = write_topics(
            "default-gate-typo",
            "topics:\n  - {family: france-pres-27, budget_usd: 60}\n\
             default_topic_budget: 30\ndefault_only_below_util: 50%\n",
        );
        let v = view_with_topics(
            p.to_str().unwrap(),
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        assert!(v.describe().contains("default_only_below_util"), "{}", v.describe());
        assert!(!v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// ...but an ABSENT gate is still a configuration, not damage: most families
    /// in the live file have no `only_below_util` of their own.
    #[test]
    fn an_absent_only_below_util_is_still_just_no_gate() {
        let p = write_topics(
            "gate-absent",
            "topics:\n  - {family: nobel-peace-26, budget_usd: 80}\ndefault_topic_budget: 30\n",
        );
        let v = view_with_topics(
            p.to_str().unwrap(),
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        assert!(!v.describe().contains("UNUSABLE"), "{}", v.describe());
        assert!(v.check(&rel("xvus-nobel-peace-26-djt"), Venue::Kalshi, 5, None).allowed);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// A view with real per-topic budgets whose named relationships are all
    /// `oracle_risk=low`, so the per-rel TAIL cap (300) is not what refuses —
    /// these tests are about the topic budget and must not pass or fail on a
    /// different gate. `view_with_topics` registers only `r1`, and everything
    /// else defaults to `high` (tail cap 75).
    fn view_topics_low(topics: &str, rels: &[&str]) -> RiskView {
        view_topics_low_on(&valid_exec(), topics, rels)
    }

    fn view_topics_low_on(exec: &str, topics: &str, rels: &[&str]) -> RiskView {
        let mut o = HashMap::new();
        for r in rels {
            o.insert((*r).to_string(), "low".to_string());
        }
        RiskView::load(
            exec,
            topics,
            vec![
                ("kalshi".to_string(), "1000".to_string()),
                ("polymarket_us".to_string(), "1000".to_string()),
            ],
            o,
        )
    }

    /// `main`'s `rel_meta` shape: id -> (title, class).
    fn meta_for(rel_id: &str, class: &str) -> HashMap<String, (String, String)> {
        let mut m = HashMap::new();
        m.insert(rel_id.to_string(), (String::new(), class.to_string()));
        m
    }

    // ---- releasing the exposure a close has already returned ----

    /// One lot, closed once. `release_closed` is handed the WHOLE ledger every
    /// cycle, so the thing that must hold is that re-reading it is inert.
    #[test]
    fn a_close_is_released_once_however_often_the_ledger_is_reread() {
        let v = funded("low");
        v.record_open("r1", "cross-venue-equivalent", 20.0);
        let closed = vec![("r1".to_string(), 1_700_000_000.0, 5.0)];
        let meta = meta_for("r1", "cross-venue-equivalent");
        assert_eq!(v.release_closed(&closed, &meta), (1, 5.0));
        assert_eq!(v.open_ct("r1"), 15.0);
        for _ in 0..5 {
            assert_eq!(v.release_closed(&closed, &meta), (0, 0.0), "re-reads must be inert");
        }
        assert_eq!(v.open_ct("r1"), 15.0);
    }

    /// One lot, closed in two pieces by two records that name the same
    /// `closes_ts`. Each is its own close: keyed on the lot they share, the
    /// second read as already applied and stayed charged until a restart.
    #[test]
    fn a_lot_closed_in_pieces_releases_every_piece() {
        let v = funded("low");
        v.record_open("r1", "cross-venue-equivalent", 5.0);
        let meta = meta_for("r1", "cross-venue-equivalent");
        let rec = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
        let mut ledger = vec![
            rec(r#"{"status":"open","relationship_id":"r1","ts":1.0,"qty":5}"#),
            rec(r#"{"status":"unwound","relationship_id":"r1","ts":2.0,"closes_ts":1.0,"qty":3}"#),
        ];
        assert_eq!(v.release_closed(&crate::ledger::closed_lots(ledger.clone()), &meta), (1, 3.0));
        ledger.push(rec(
            r#"{"status":"unwound","relationship_id":"r1","ts":3.0,"closes_ts":1.0,"qty":2}"#,
        ));
        assert_eq!(v.release_closed(&crate::ledger::closed_lots(ledger), &meta), (1, 2.0));
        assert_eq!(v.open_ct("r1"), 0.0);
    }

    /// THE TRAP THIS FIELD EXISTS FOR. `seed_exposure_from_ledger` folds
    /// `unwound` against `open`, so a close already in the ledger at startup is
    /// spent before the process is up. Starting the seen-set empty would take
    /// the entire close history out a SECOND time on the first poll.
    #[test]
    fn the_closes_the_seed_already_netted_are_not_subtracted_again() {
        let v = funded("low");
        // What the seed does: book the NET, then declare the closes spent.
        v.record_open("r1", "cross-venue-equivalent", 15.0);
        let history = vec![("r1".to_string(), 1_700_000_000.0, 5.0)];
        v.seed_released(&history);
        let meta = meta_for("r1", "cross-venue-equivalent");
        assert_eq!(v.release_closed(&history, &meta), (0, 0.0));
        assert_eq!(v.open_ct("r1"), 15.0, "the seed already netted this close");
    }

    /// A close whose open record this view never booked must not push the
    /// entry below zero: negative exposure hands out headroom that does not
    /// exist, which is the one direction this may never fail in.
    #[test]
    fn releasing_never_drives_an_entry_negative() {
        let v = funded("low");
        v.record_open("r1", "cross-venue-equivalent", 3.0);
        let closed = vec![("r1".to_string(), 1_700_000_000.0, 99.0)];
        v.release_closed(&closed, &meta_for("r1", "cross-venue-equivalent"));
        assert_eq!(v.open_ct("r1"), 0.0);
        assert_eq!(v.utilization(), 0.0, "and no phantom headroom anywhere else");
    }

    /// `record_open` charges three maps, so a release that only credited
    /// `by_rel` would leave the class and the topic charged forever — the
    /// original bug, moved rather than fixed.
    #[test]
    fn release_gives_back_the_class_and_the_topic_not_only_the_relationship() {
        let p = write_topics(
            "release-3maps",
            "topics:\n  - {family: nobel-peace-26, budget_usd: 80}\ndefault_topic_budget: 30\n",
        );
        let rel_id = "xvus-nobel-peace-26-djt";
        let v = view_topics_low(p.to_str().unwrap(), &[rel_id]);
        v.record_open(rel_id, "cross-venue-equivalent", 80.0);
        let d = v.check(&rel(rel_id), Venue::Kalshi, 5, None);
        assert!(!d.allowed, "80 of 80 is full");
        assert!(d.reasons.iter().any(|r| r.contains("topic budget")), "{:?}", d.reasons);
        let closed = vec![(rel_id.to_string(), 1_700_000_000.0, 20.0)];
        let released = v.release_closed(&closed, &meta_for(rel_id, "cross-venue-equivalent"));
        assert_eq!(released, (1, 20.0));
        let d2 = v.check(&rel(rel_id), Venue::Kalshi, 5, None);
        assert!(d2.allowed, "the topic budget must come back too: {:?}", d2.reasons);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// THE 2026-08-21 REGRESSION, to the contract. `time-poty-26` refused
    /// `185+5 > 185` for the back half of a run while the book held 175 — the
    /// extra 10 were lots the engine had itself exited hours earlier, and 100%
    /// of that run's refusals were this one line. Before `release_closed` the
    /// only cure was a restart.
    #[test]
    fn an_exit_frees_its_topic_budget_without_a_restart() {
        let p = write_topics(
            "release-poty",
            "topics:\n  - {family: time-poty-26, budget_usd: 185}\ndefault_topic_budget: 30\n",
        );
        // The live book's own shape: one family, three relationships.
        let (pope, mamdani, ai) = (
            "xvus-time-poty-26-popeleoxiv",
            "xvus-time-poty-26-zohranmamdani",
            "xvus-time-poty-26-artificialintelligence",
        );
        // The wide bankroll, so the 185-contract event clears its own cap and
        // the topic budget is what binds.
        let v = view_topics_low_on(&wide_exec(), p.to_str().unwrap(), &[pope, mamdani, ai]);
        let meta = meta_for(pope, "cross-venue-equivalent");
        // 185 charged. 175 of it is real; the other 10 are two 5-lots this
        // process exited hours ago and went on being charged for.
        v.record_open(mamdani, "cross-venue-equivalent", 102.0);
        v.record_open(pope, "cross-venue-equivalent", 68.0);
        v.record_open(ai, "cross-venue-equivalent", 15.0);
        let d = v.check(&rel(pope), Venue::Kalshi, 5, None);
        assert!(!d.allowed);
        assert!(d.reasons.iter().any(|r| r.contains("185+5 > 185")), "{:?}", d.reasons);
        let closed = vec![
            (pope.to_string(), 1_786_247_562.603_515_3, 5.0),
            (pope.to_string(), 1_786_273_409.747_190_5, 5.0),
        ];
        assert_eq!(v.release_closed(&closed, &meta), (2, 10.0));
        assert_eq!(v.open_ct(pope), 58.0, "the lots the venues actually hold");
        let d2 = v.check(&rel(pope), Venue::Kalshi, 5, None);
        assert!(d2.allowed, "175 + 5 fits under 185 — the order the phantom refused: {:?}", d2.reasons);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// THE PER-EVENT CAP: every candidate on one question shares one settlement,
    /// so together they may not put more than 15% of NAV at risk. $980 x 0.15 =
    /// $147. Another event is untouched, and the refused quote is told how much
    /// the event WILL take, so the quoter can re-size it the way it re-sizes to
    /// a topic budget.
    #[test]
    fn one_event_may_not_risk_more_than_15pct_of_nav() {
        let (a, b, c) = (
            "xvus-time-poty-26-popeleoxiv",
            "xvus-time-poty-26-zohranmamdani",
            "xvus-time-poty-26-elonmusk",
        );
        let other = "xvus-nobel-peace-26-mykolakuleba";
        let v = view_topics_low("/nonexistent/topics.yaml", &[a, b, c, other]);
        v.record_open(a, "cross-venue-equivalent", 100.0);
        v.record_open(b, "cross-venue-equivalent", 45.0);

        let d = v.check(&rel(c), Venue::Kalshi, 5, None);
        assert!(!d.allowed, "{:?}", d.reasons);
        assert!(
            d.reasons.iter().any(|r| r == "per-event loss cap [xvus-time-poty-26]: 145.00+5 > 147.00"),
            "{:?}",
            d.reasons
        );
        assert_eq!(d.topic_headroom, Some(2), "the room the event has left, floored");

        let d = v.check(&rel(other), Venue::Kalshi, 5, None);
        assert!(d.allowed, "a different event: {:?}", d.reasons);
        assert!(d.topic_headroom.unwrap() >= 142, "{:?}", d.topic_headroom);
    }

    /// Only a filled contract can lose money on a rule divergence, so a quote
    /// resting on one candidate leaves the event's room to its sibling, and the
    /// event stops adding when fills reach the cap. $147 cap.
    #[test]
    fn a_resting_quote_on_a_sibling_candidate_leaves_the_events_room_alone() {
        let (a, b) = ("xvus-tsla-q3-deliv-q3-above-440k", "xvus-tsla-q3-deliv-q3-above-460k");
        let v = view_topics_low("/nonexistent/topics.yaml", &[a, b]);
        v.record_open(a, "cross-venue-equivalent", 140.0);
        assert!(v.check(&rel(a), Venue::Kalshi, 5, Some(("K", BookSide::Bid))).allowed);
        assert!(v.check(&rel(b), Venue::Kalshi, 5, Some(("K", BookSide::Bid))).allowed);

        v.record_open(a, "cross-venue-equivalent", 5.0);
        v.consume(a, "K", BookSide::Bid, 5.0);
        let d = v.check(&rel(b), Venue::Kalshi, 5, Some(("K", BookSide::Ask)));
        assert!(
            d.reasons.iter().any(|r| r.starts_with("per-event loss cap [xvus-tsla-q3-deliv-q3-above]")),
            "{:?}",
            d.reasons
        );
    }

    /// A STANDARD AND AN INVERSE BASKET LOSE IN OPPOSITE BRANCHES, so a quote
    /// that would open the side the event is short of costs its tail nothing.
    /// $147 cap; 140 standard contracts held across two candidates.
    #[test]
    fn a_quote_on_the_branch_that_is_not_the_worst_costs_the_event_nothing() {
        let (a, b) = ("xvus-time-poty-26-zohranmamdani", "xvus-time-poty-26-ai");
        let v = view_topics_low("/nonexistent/topics.yaml", &[a, b]);
        v.record_open(a, "cross-venue-equivalent", 100.0);
        v.record_open(b, "cross-venue-equivalent", 40.0);
        v.set_directed(HashMap::from([(a.to_string(), (100.0, 0.0)), (b.to_string(), (40.0, 0.0))]));

        // Buying Kalshi YES or selling PM-US YES opens another standard basket.
        for (venue, market, side) in [(Venue::Kalshi, "K", BookSide::Bid), (Venue::PolymarketUs, "P", BookSide::Ask)] {
            let d = v.check(&rel(a), venue, 25, Some((market, side)));
            assert!(
                d.reasons.iter().any(|r| r == "per-event loss cap [xvus-time-poty-26]: 140.00+25 > 147.00"),
                "{venue:?} {side:?}: {:?}",
                d.reasons
            );
            assert_eq!(d.topic_headroom, Some(7));
        }
        // The reverse opens an inverse one, which only ever offsets.
        for (venue, market, side) in [(Venue::Kalshi, "K", BookSide::Ask), (Venue::PolymarketUs, "P", BookSide::Bid)] {
            let d = v.check(&rel(a), venue, 25, Some((market, side)));
            assert!(d.allowed, "{venue:?} {side:?}: {:?}", d.reasons);
            v.release(a, market, side);
        }
    }

    /// A take-take IOC is a fill in flight, so it counts on the tail caps, and
    /// two in flight on one pair spend the event's room on their worse side: every
    /// fill of the ask shrinks the branch the bid grows.
    #[test]
    fn in_flight_iocs_spend_the_events_room_on_their_worse_side() {
        let (a, b) = ("xvus-time-poty-26-zohranmamdani", "xvus-time-poty-26-ai");
        let v = view_topics_low("/nonexistent/topics.yaml", &[a, b]);
        v.record_open(a, "cross-venue-equivalent", 100.0);
        v.set_directed(HashMap::from([(a.to_string(), (100.0, 0.0))]));
        assert!(v.check_ioc(&rel(a), Venue::Kalshi, 25, "t1", BookSide::Bid).allowed);
        assert!(v.check_ioc(&rel(a), Venue::Kalshi, 25, "t2", BookSide::Ask).allowed);
        // 100 + 25 on the standard branch; the ask's 25 sits on the other one.
        let d = v.check(&rel(b), Venue::Kalshi, 25, Some(("K", BookSide::Bid)));
        assert!(
            d.reasons.iter().any(|r| r == "per-event loss cap [xvus-time-poty-26]: 125.00+25 > 147.00"),
            "{:?}",
            d.reasons
        );
        assert_eq!(d.topic_headroom, Some(22));
    }

    /// The relationship's own tail cap is a line to stop adding at, like the
    /// topic's and the event's, so the room under it is what a refused clip is
    /// told it may shrink to. A medium relationship caps at 150: holding 100,
    /// a clip of 87 is refused and 50 is what still fits.
    #[test]
    fn the_room_under_the_relationships_tail_cap_is_what_a_refused_clip_may_shrink_to() {
        let v = view_with_configs(
            &wide_exec(),
            "/nonexistent/topics.yaml",
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "medium",
        );
        v.record_open("r1", "cross-venue-equivalent", 100.0);
        let d = v.check(&rel("r1"), Venue::Kalshi, 87, Some(("K", BookSide::Bid)));
        assert!(d.reasons.iter().any(|r| r.contains("per-relationship tail cap")), "{:?}", d.reasons);
        assert_eq!(d.topic_headroom, Some(50));
        assert!(v.check(&rel("r1"), Venue::Kalshi, 50, Some(("K", BookSide::Bid))).allowed);
    }

    /// The topic budget reads fills: two clips rest on a budget with room for
    /// one, and it stops adding once one of them has filled.
    #[test]
    fn a_resting_quote_does_not_spend_a_topic_budget() {
        let p = write_topics("rest-topic", "topics:\n  - {family: mid26, budget_usd: 60}\ndefault_topic_budget: 300\n");
        let (a, b) = ("xvus-mid26-gov-nv-r", "xvus-mid26-gov-ia-d");
        let v = view_topics_low(p.to_str().unwrap(), &[a, b]);
        assert!(v.check(&rel(a), Venue::Kalshi, 50, Some(("K", BookSide::Bid))).allowed);
        assert!(v.check(&rel(b), Venue::Kalshi, 50, Some(("K", BookSide::Bid))).allowed);

        v.record_open(a, "cross-venue-equivalent", 50.0);
        v.consume(a, "K", BookSide::Bid, 50.0);
        let d = v.check(&rel(b), Venue::Kalshi, 50, Some(("K", BookSide::Ask)));
        assert!(
            d.reasons.iter().any(|r| r == "topic budget [mid26]: 50+50 > 60"),
            "{:?}",
            d.reasons
        );
    }

    /// ...while a take-take IOC about to fill does spend it.
    #[test]
    fn an_in_flight_ioc_spends_the_topic_budget_and_the_per_rel_cap() {
        let p = write_topics("ioc-topic", "topics:\n  - {family: mid26, budget_usd: 60}\ndefault_topic_budget: 300\n");
        let (a, b) = ("xvus-mid26-gov-nv-r", "xvus-mid26-gov-ia-d");
        let v = view_topics_low(p.to_str().unwrap(), &[a, b]);
        assert!(v.check_ioc(&rel(a), Venue::Kalshi, 50, "t1", BookSide::Bid).allowed);
        let d = v.check_ioc(&rel(b), Venue::Kalshi, 50, "t2", BookSide::Bid);
        assert!(
            d.reasons.iter().any(|r| r == "topic budget [mid26]: 50+50 > 60"),
            "{:?}",
            d.reasons
        );

        let w = funded_deep("low");
        assert!(w.check_ioc(&rel("r1"), Venue::Kalshi, 160, "t1", BookSide::Bid).allowed);
        let d = w.check_ioc(&rel("r1"), Venue::Kalshi, 160, "t2", BookSide::Bid);
        assert!(d.reasons.iter().any(|r| r.contains("per-relationship")), "{:?}", d.reasons);
    }

    /// Resting quotes spend the global cap, even though no relationship's own
    /// tail cap counts them, but only up to [`RESTING_BURST_CT`]: four resting
    /// 100-lots count as 300, so a fifth still rests, and a filled book adds in
    /// full on top of the burst. $980 bankroll x 0.50.
    #[test]
    fn resting_quotes_spend_the_global_cap_only_up_to_the_burst() {
        let exec = write_exec("rest-global", "bankroll_usd: 980\nper_class_cap: 5\n");
        let rels = ["r1", "r2", "r3", "r4", "r5", "r6"];
        let v = view_topics_low_on(exec.to_str().unwrap(), "/nonexistent/topics.yaml", &rels);
        for r in &rels[..5] {
            assert!(v.check(&rel(r), Venue::Kalshi, 100, Some(("K", BookSide::Bid))).allowed, "{r}");
        }
        v.record_open("f1", "cross-venue-equivalent", 50.0);
        v.record_open("f2", "cross-venue-equivalent", 50.0);
        let d = v.check(&rel("r6"), Venue::Kalshi, 100, Some(("K", BookSide::Bid)));
        assert!(d.reasons.iter().any(|r| r.contains("global cap: 400+100")), "{:?}", d.reasons);
    }

    /// A resting quote's hedge charges that venue's cash up to the same burst,
    /// not cumulatively, while a fill's hedge counts in full: on $400 of PM-US
    /// cash, six 100-lots hedged there all rest (100 + 300 <= 400), and one
    /// 10-lot fill's hedge on top refuses the seventh.
    #[test]
    fn resting_hedges_charge_the_hedge_venue_only_up_to_the_burst() {
        let rels = ["r1", "r2", "r3", "r4", "r5", "r6", "r7"];
        let mut o = HashMap::new();
        for r in rels {
            o.insert(r.to_string(), "low".to_string());
        }
        let v = RiskView::load(
            &wide_exec(),
            "/nonexistent/topics.yaml",
            vec![
                ("kalshi".to_string(), "1000".to_string()),
                ("polymarket_us".to_string(), "400".to_string()),
            ],
            o,
        );
        for r in &rels[..6] {
            let d = v.check(&rel(r), Venue::Kalshi, 100, Some(("K", BookSide::Bid)));
            assert!(d.allowed, "{r}: {:?}", d.reasons);
        }
        v.charge_hedge(Venue::PolymarketUs, 10.0);
        let d = v.check(&rel("r7"), Venue::Kalshi, 100, Some(("K", BookSide::Bid)));
        assert!(
            d.reasons.iter().any(|r| r == "insufficient polymarket_us balance: 410 > 400"),
            "{:?}",
            d.reasons
        );
    }

    /// Every resting quote may fill, and each fill must be hedged on the other
    /// venue, so resting quotes charge that venue's cash cumulatively. The
    /// balance alone cannot see them: nothing has left the account yet.
    #[test]
    fn resting_quotes_charge_the_cash_their_hedges_would_need() {
        let rels = ["r1", "r2", "r3"];
        let mut o = HashMap::new();
        for r in rels {
            o.insert(r.to_string(), "low".to_string());
        }
        let v = RiskView::load(
            &valid_exec(),
            "/nonexistent/topics.yaml",
            vec![
                ("kalshi".to_string(), "1000".to_string()),
                ("polymarket_us".to_string(), "100".to_string()),
            ],
            o,
        );
        assert!(v.check(&rel("r1"), Venue::Kalshi, 40, Some(("K", BookSide::Bid))).allowed);
        assert!(v.check(&rel("r2"), Venue::Kalshi, 40, Some(("K", BookSide::Bid))).allowed);
        let d = v.check(&rel("r3"), Venue::Kalshi, 40, Some(("K", BookSide::Bid)));
        assert!(
            d.reasons.iter().any(|r| r == "insufficient polymarket_us balance: 120 > 100"),
            "{:?}",
            d.reasons
        );

        let amend = v.check(&rel("r1"), Venue::Kalshi, 40, Some(("K", BookSide::Bid)));
        assert!(amend.allowed, "an amend is not charged for itself: {:?}", amend.reasons);

        v.release("r2", "K", BookSide::Bid);
        assert!(v.check(&rel("r3"), Venue::Kalshi, 40, Some(("K", BookSide::Bid))).allowed);
    }

    /// A fill leaves the reservations at once and the balance only moves at the
    /// next poll, so its hedge stays charged across that gap, partial or whole,
    /// and a reading already under way when it filled does not clear it.
    #[test]
    fn a_filled_quotes_hedge_stays_charged_until_a_reading_that_began_after_it() {
        let mut o = HashMap::new();
        for r in ["r1", "r2", "r3"] {
            o.insert(r.to_string(), "low".to_string());
        }
        let balances = || {
            vec![
                ("kalshi".to_string(), "1000".to_string()),
                ("polymarket_us".to_string(), "100".to_string()),
            ]
        };
        let v = RiskView::load(&valid_exec(), "/nonexistent/topics.yaml", balances(), o);
        assert!(v.check(&rel("r1"), Venue::Kalshi, 40, Some(("K", BookSide::Bid))).allowed);
        assert!(v.check(&rel("r2"), Venue::Kalshi, 40, Some(("K", BookSide::Bid))).allowed);
        let refused = |v: &RiskView| {
            let d = v.check(&rel("r3"), Venue::Kalshi, 40, Some(("K", BookSide::Bid)));
            d.reasons.iter().any(|r| r == "insufficient polymarket_us balance: 120 > 100")
        };
        assert!(refused(&v));

        let under_way = Instant::now();
        v.consume("r1", "K", BookSide::Bid, 15.0);
        v.charge_hedge(Venue::PolymarketUs, 15.0);
        assert!(refused(&v), "a partial fill");
        v.consume("r1", "K", BookSide::Bid, 25.0);
        v.charge_hedge(Venue::PolymarketUs, 25.0);
        assert!(refused(&v), "the whole clip");

        v.hedges_read(under_way);
        assert!(refused(&v), "that reading began before the fill");

        v.hedges_read(Instant::now());
        assert!(v.check(&rel("r3"), Venue::Kalshi, 40, Some(("K", BookSide::Bid))).allowed);
    }

    /// Resting quotes hold the hedge venue's cash against a take-take entry too.
    #[test]
    fn resting_quotes_refuse_an_ioc_the_hedge_cash_cannot_cover() {
        let mut o = HashMap::new();
        o.insert("r1".to_string(), "low".to_string());
        o.insert("r2".to_string(), "low".to_string());
        let v = RiskView::load(
            &valid_exec(),
            "/nonexistent/topics.yaml",
            vec![
                ("kalshi".to_string(), "1000".to_string()),
                ("polymarket_us".to_string(), "100".to_string()),
            ],
            o,
        );
        assert!(v.check(&rel("r1"), Venue::Kalshi, 80, Some(("K", BookSide::Bid))).allowed);
        let d = v.check_ioc(&rel("r2"), Venue::Kalshi, 30, "t1", BookSide::Bid);
        assert!(
            d.reasons.iter().any(|r| r == "insufficient polymarket_us balance: 110 > 100"),
            "{:?}",
            d.reasons
        );
    }

    /// `admits` asks what `check` would decide and changes nothing, so a sweep
    /// of the resting book can neither reserve nor skew the gauges.
    #[test]
    fn admits_reads_the_gate_without_reserving_or_counting() {
        let p = write_topics("admits", "topics:\n  - {family: mid26, budget_usd: 60}\ndefault_topic_budget: 300\n");
        let (a, b) = ("xvus-mid26-gov-nv-r", "xvus-mid26-gov-ia-d");
        let v = view_topics_low(p.to_str().unwrap(), &[a, b]);
        assert!(v.check(&rel(a), Venue::Kalshi, 50, Some(("K", BookSide::Bid))).allowed);
        assert!(v.check(&rel(b), Venue::Kalshi, 50, Some(("K", BookSide::Bid))).allowed);
        let (before, reserved) = (v.stats(), v.reserved_ct());

        assert!(v.admits(&rel(b), Venue::Kalshi, 50, ("K", BookSide::Bid)));
        v.record_open(a, "cross-venue-equivalent", 50.0);
        assert!(!v.admits(&rel(b), Venue::Kalshi, 50, ("K", BookSide::Bid)));
        assert!(!v.admits(&rel(a), Venue::Kalshi, 50, ("K", BookSide::Ask)));
        assert!(v.admits(&rel(b), Venue::Kalshi, 10, ("K", BookSide::Bid)));

        assert_eq!((v.stats(), v.reserved_ct()), (before, reserved));
    }

    /// Over the cap, an order that does not grow the tail still opens: it is
    /// sized to what it can add before its own branch becomes the worst.
    #[test]
    fn an_event_over_its_cap_still_takes_the_side_that_does_not_grow_it() {
        let a = "xvus-time-poty-26-zohranmamdani";
        let v = view_topics_low("/nonexistent/topics.yaml", &[a]);
        v.record_open(a, "cross-venue-equivalent", 149.0);
        v.set_directed(HashMap::from([(a.to_string(), (149.0, 0.0))]));
        assert!(!v.check(&rel(a), Venue::Kalshi, 1, Some(("K", BookSide::Bid))).allowed);
        let d = v.check(&rel(a), Venue::Kalshi, 1, Some(("K", BookSide::Ask)));
        assert!(d.allowed, "{:?}", d.reasons);
    }

    /// WHAT THE LEDGER HAS NOT DIRECTED LOSES BOTH WAYS. A fill the ledger has
    /// not booked, an undischarged hedge's seed, a reading that claims more
    /// than is open, and any relationship that is not a Kalshi-to-PM pair are
    /// all charged in full, as the gross cap charged everything.
    #[test]
    fn exposure_of_unknown_direction_is_charged_in_both_branches() {
        let a = "xvus-time-poty-26-zohranmamdani";
        let v = view_topics_low("/nonexistent/topics.yaml", &[a]);
        v.record_open(a, "cross-venue-equivalent", 140.0);
        let refused = |v: &RiskView, r: &Rel| {
            let d = v.check(r, Venue::Kalshi, 25, Some(("K", BookSide::Ask)));
            d.reasons.iter().any(|r| r.starts_with("per-event loss cap [xvus-time-poty-26]: 140.00+25"))
        };
        assert!(refused(&v, &rel(a)), "no ledger reading");
        v.set_directed(HashMap::from([(a.to_string(), (200.0, 0.0))]));
        assert!(refused(&v, &rel(a)), "a reading above what is open");
        v.set_directed(HashMap::from([(a.to_string(), (140.0, 0.0))]));
        assert!(!refused(&v, &rel(a)), "the same reading, consistent");
        let mut implies = rel(a);
        implies.rtype = RelType::Implies;
        implies.legs[1].venue = Venue::Kalshi;
        assert!(refused(&v, &implies), "not a two-venue pair");
        assert!(
            v.check(&rel(a), Venue::Kalshi, 25, None).reasons.iter().any(|r| r.starts_with("per-event loss cap")),
            "a check that names no side"
        );
    }

    /// THE NAKED LIMIT: past 15% of NAV in worst-case naked loss, nothing new
    /// opens on ANY event, and the refusal says what lifts it. Before the hedge
    /// loop has published a reading there is no check at all (bench and replay
    /// never publish one), rather than a check against a zero nobody measured.
    #[test]
    fn past_the_naked_limit_nothing_new_opens_anywhere() {
        let v = funded("low");
        assert_eq!(v.naked_gauge(), None);
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed, "no reading: no check");

        v.set_naked_worst(140.0);
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed, "under $147");

        v.set_naked_worst(150.0);
        let d = v.check(&rel("r1"), Venue::Kalshi, 5, None);
        assert!(!d.allowed);
        assert_eq!(
            d.reasons,
            vec!["book-wide naked limit: worst case $150.00 > $147.00 — no new entries until \
                  a naked leg is hedged or sold back"
                .to_string()]
        );
        assert_eq!(v.reserved_ct(), 0.0, "a refusal reserves nothing");
        let (w, cap) = v.naked_gauge().unwrap();
        assert_eq!(w, 150.0);
        assert!((cap - 147.0).abs() < 1e-9, "{cap}");

        v.set_naked_worst(120.0);
        assert!(v.check(&rel("r1"), Venue::Kalshi, 5, None).allowed, "hedged back under: open again");
    }

    /// An id the registry cannot classify was seeded under `unknown`
    /// (`seed_exposure_from_ledger`), so it must be released from `unknown`
    /// too — releasing it from anywhere else leaves that class charged.
    #[test]
    fn an_unregistered_relationship_is_released_from_the_class_it_was_booked_under() {
        let v = funded("low");
        v.record_open("ghost", "unknown", 12.0);
        let closed = vec![("ghost".to_string(), 1_700_000_000.0, 12.0)];
        assert_eq!(v.release_closed(&closed, &HashMap::new()), (1, 12.0));
        assert_eq!(v.open_ct("ghost"), 0.0);
        assert_eq!(v.utilization(), 0.0);
    }

    // ---- the deployment ceiling follows live NAV ----

    /// THE CHANGE. `bankroll_usd: 980` x `GLOBAL_CAP` 0.50 capped the book at
    /// $490 against a measured NAV of $1,001 — half of NAV undeployable by
    /// construction, with $603 in cash earning nothing beside a book carrying
    /// 23.31%/yr.
    #[test]
    fn the_cap_follows_live_nav_not_the_hand_typed_bankroll() {
        let v = funded("low");
        assert_eq!(v.global_cap_usd(), 490.0, "the configured cap, before any venue answers");
        // The live book on 2026-08-21: $603.29 cash, 430 open contracts.
        v.record_open("r1", "cross-venue-equivalent", 430.0);
        v.set_live_balances(vec![
            ("kalshi".to_string(), "314.5661".to_string()),
            ("polymarket_us".to_string(), "288.72805".to_string()),
        ])
        .expect("a real reading");
        let cap = v.global_cap_usd();
        assert!((cap - 0.85 * (603.29415 + 430.0)).abs() < 0.01, "cap was {cap}");
        assert!(cap > 850.0, "the ceiling roughly doubles: {cap}");
    }

    /// Deploying moves a dollar from cash to book, and NAV holds both, so the
    /// ceiling must NOT move as capital is put to work. A cap that fell as we
    /// deployed would chase its own tail.
    #[test]
    fn deploying_capital_does_not_move_the_ceiling() {
        let v = funded("low");
        v.set_live_balances(vec![("kalshi".to_string(), "500".to_string())]).unwrap();
        let before = v.global_cap_usd();
        // 100 contracts bought for ~$100 of the cash.
        v.record_open("r1", "cross-venue-equivalent", 100.0);
        v.set_live_balances(vec![("kalshi".to_string(), "400".to_string())]).unwrap();
        assert!((v.global_cap_usd() - before).abs() < 0.01, "{} vs {before}", v.global_cap_usd());
    }

    /// THE EXIT-STAMPEDE GUARD. Entry is already fail-closed on a stale
    /// balance — `spendable` yields nothing and every venue reads $0 — but
    /// routing staleness through the CAP too would pin `utilization` at 1.0,
    /// charge the ceiling hurdle and tell `crate::unwind` to liquidate. So an
    /// expired reading reverts UP to the configured cap, never down.
    #[test]
    fn a_stale_reading_reverts_to_the_configured_cap_rather_than_shrinking_it() {
        let v = funded("low");
        v.record_open("r1", "cross-venue-equivalent", 430.0);
        v.set_live_balances(vec![("kalshi".to_string(), "600".to_string())]).unwrap();
        assert!(v.global_cap_usd() > 850.0);
        // Age the reading past BALANCE_MAX_AGE.
        {
            let mut g = v.balances.lock().expect("balances");
            if let Cash::Live { pairs, .. } = &*g {
                *g = Cash::Live {
                    pairs: pairs.clone(),
                    at: Instant::now() - BALANCE_MAX_AGE - Duration::from_secs(1),
                };
            }
        }
        assert_eq!(v.global_cap_usd(), 490.0, "back to the configured ceiling, not below the book");
        assert!(v.utilization() < 1.0, "and the exit hurdle is not pinned at its ceiling");
    }

    /// `--balance` is a hand-typed constant that was $67.14 stale the last
    /// time anyone checked (audit C13). It funds the gate; it must not size
    /// the ceiling, or the dry-run shadow's decisions stop being pinned.
    #[test]
    fn a_declared_balance_does_not_move_the_ceiling() {
        let v = view(vec![("kalshi", "9000"), ("polymarket_us", "9000")], "low");
        assert_eq!(v.global_cap_usd(), 490.0);
    }

    /// A damaged `exec.yaml` forces the bankroll to $0, and live cash must not
    /// quietly undo that.
    #[test]
    fn a_corrupt_exec_still_forces_a_zero_cap_even_with_live_cash() {
        let p = write_exec("cap-corrupt-nav", "bankroll_usd: not-a-number
");
        let v = view_with_configs(
            p.to_str().unwrap(),
            "/nonexistent/topics.yaml",
            vec![("kalshi", "1000"), ("polymarket_us", "1000")],
            "low",
        );
        v.set_live_balances(vec![("kalshi".to_string(), "5000".to_string())]).unwrap();
        assert_eq!(v.global_cap_usd(), 0.0);
        let _ = std::fs::remove_dir_all(p.parent().unwrap());
    }

    /// Both venues, live: a basket spends on both legs, so a one-venue live
    /// reading is a cash REFUSAL fixture and would mask what these test.
    fn live_both(v: &RiskView, each: &str) {
        v.set_live_balances(vec![
            ("kalshi".to_string(), each.to_string()),
            ("polymarket_us".to_string(), each.to_string()),
        ])
        .expect("a real reading");
    }

    /// THE REGRESSION THIS FIXES. `global_cap_usd` went NAV-derived while
    /// `check` went on gating against the hand-typed strings, so the hurdle
    /// floated on $874 of NAV while the refusal still fired at $490. Live it
    /// read `class cap: 481+25 > 490.0` under a 9.97%/yr hurdle. The ceiling
    /// the gate enforces and the one the hurdle divides by are ONE number.
    ///
    /// The book is spread over three relationships because 400 contracts on
    /// ONE would breach the 300 per-rel cap first, and the test would pass
    /// while proving nothing about the global ceiling.
    #[test]
    fn the_nav_ceiling_reaches_the_gate_not_only_the_hurdle() {
        let v = view_topics_low("/nonexistent/topics.yaml", &["r1", "r2", "r3", "r4"]);
        for (r, q) in [("r2", 140.0), ("r3", 140.0), ("r4", 120.0)] {
            v.record_open(r, "cross-venue-equivalent", q);
        }
        live_both(&v, "300");
        // NAV = 600 cash + 400 book; 0.85 x 1000 = 850.
        assert!((v.global_cap_usd() - 850.0).abs() < 0.01, "{}", v.global_cap_usd());
        // 400 + 25 is far under 850. Under the old $490 ceiling, with
        // reservations folded in, this is exactly where the live engine refused.
        let d = v.check(&rel("r1"), Venue::Kalshi, 25, None);
        assert!(d.allowed, "the gate is still on the old ceiling: {:?}", d.reasons);
    }

    /// `exec.yaml` sets `per_class_cap` to 0.50 *because* that equals
    /// `GLOBAL_CAP`, so the class dimension stops being a separate constraint.
    /// Raising only the global fraction would put class back in the way at
    /// 0.50 x NAV, refusing before the global cap ever spoke.
    #[test]
    fn the_class_dimension_stays_inert_under_the_nav_ceiling() {
        let v = view_topics_low("/nonexistent/topics.yaml", &["r1", "r2", "r3", "r4", "r5"]);
        for r in ["r2", "r3", "r4", "r5"] {
            v.record_open(r, "cross-venue-equivalent", 130.0);
        }
        live_both(&v, "300");
        // NAV = 600 + 520 = 1120 -> global 952. A class cap left at 0.50 would
        // be 560, and 520 + 25 would breach it.
        let d = v.check(&rel("r1"), Venue::Kalshi, 25, None);
        assert!(
            !d.reasons.iter().any(|r| r.contains("class cap")),
            "class must not bind before global: {:?}",
            d.reasons
        );
        assert!(d.allowed, "{:?}", d.reasons);
    }

    /// The per-relationship cap is an absolute 300 contracts, not a fraction of
    /// anything. A bigger account must not widen a CONCENTRATION limit.
    #[test]
    fn the_per_relationship_cap_does_not_grow_with_nav() {
        let v = view_topics_low("/nonexistent/topics.yaml", &["r1"]);
        v.record_open("r1", "cross-venue-equivalent", 290.0);
        live_both(&v, "9000");
        let d = v.check(&rel("r1"), Venue::Kalshi, 25, None);
        assert!(
            d.reasons.iter().any(|r| r.contains("per-relationship tail cap")),
            "300 is absolute however rich we get: {:?}",
            d.reasons
        );
    }
    fn capital_account(cash:&str, equity:&str)->arb_venue::gateway::capital::AccountCapital {
        arb_venue::gateway::capital::AccountCapital {available_cash_usd:cash.into(),reserved_cash_usd:"0".into(),
            positions_value_usd:format!("{}",equity.parse::<f64>().unwrap()-cash.parse::<f64>().unwrap()),equity_usd:equity.into(),valuation:"test".into(),holdings:vec![]}
    }
    #[test]
    fn armed_capital_ignores_starting_cash_deposits_and_contract_face_value() {
        let v=view_with_configs(&valid_exec(),"/absent-topics",vec![("kalshi","99999"),("polymarket_us","99999")],"0");
        v.expect_live_capital();
        assert!(v.spendable().is_empty());assert_eq!(v.global_cap_usd(),0.);
        let accounts=vec![("kalshi".into(),capital_account("100","200")),("polymarket_us".into(),capital_account("300","800"))];
        v.set_live_capital(&accounts).unwrap();
        assert_eq!(v.global_cap_usd(),850.);
        assert_eq!(v.cap_over_book(99999.),850.,"contract counts do not inflate equity");
        assert_eq!(v.config_over_book(99999.).bankroll,"1000.000000");
        v.set_cached_capital(&accounts,180).unwrap();
        assert!(v.spendable().is_empty());
        assert_eq!(v.global_cap_usd(),850.,"stale cash must never restore the old $490 cap");
    }
    #[test]
    fn venue_config_needs_no_starting_bankroll() {
        let p=write_exec("venue-capital","capital_source: venue\nper_class_cap: 0.50\n");
        let v=view_with_configs(p.to_str().unwrap(),"/absent-topics",vec![],"0");
        assert!(v.caps_corrupt.is_none());v.expect_live_capital();
        v.set_live_capital(&[("kalshi".into(),capital_account("100","200")),("polymarket_us".into(),capital_account("300","800"))]).unwrap();
        assert_eq!(v.global_cap_usd(),850.);
    }

}
