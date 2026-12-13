//! The PM-US (QCX) half of the gateway. Shared types and helpers live in the
//! parent module; the differences from Kalshi are documented where they bite —
//! the create/preview body wrapper, and the cancel that refuses a client id.

use super::{spend_token, ts_ms, CancelBy, CancelRequest, PlaceRequest, Settle, Side, Tif,
            VenueGateway};
use crate::error::VenueError;
use crate::ratelimit::{Priority, RateLimiter};
use crate::resp;
use crate::sign::PmusSigner;
use crate::transport::{NotWired, Transport};
use crate::wire;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;

/// PM-US (QCX) paths. Unlike Kalshi there is no API prefix on the base
/// (`https://api.polymarket.us`), so the signed path and the URL path are the
/// same string.
const P_CREATE: &str = "/v1/orders";
const P_OPEN: &str = "/v1/orders/open";
const P_CANCEL_ALL: &str = "/v1/orders/open/cancel";
const P_CANCEL_MANY: &str = "/v1/orders/batched/cancel";
const P_BALANCES: &str = "/v1/account/balances";
const P_POSITIONS: &str = "/v1/portfolio/positions";

/// PM-US gateway. Same [`Transport`] seam and same inert default as
/// [`super::KalshiGateway`].
pub struct PmusGateway<T: Transport = NotWired> {
    pub signer: PmusSigner,
    pub limiter: Mutex<RateLimiter>,
    pub transport: T,
    settle: Settle,
}

impl PmusGateway<NotWired> {
    pub fn new(signer: PmusSigner, limiter: RateLimiter) -> Self {
        Self::with_transport(signer, limiter, NotWired)
    }
}

impl<T: Transport> PmusGateway<T> {
    pub fn with_transport(signer: PmusSigner, limiter: RateLimiter, transport: T) -> Self {
        Self {
            signer,
            limiter: Mutex::new(limiter),
            transport,
            settle: Settle::default(),
        }
    }

    pub fn with_settle(mut self, delay: std::time::Duration, attempts: u32) -> Self {
        self.settle = Settle { delay, attempts };
        self
    }

    fn call(
        &self,
        priority: Priority,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<crate::transport::Response, VenueError> {
        spend_token(&self.limiter, priority)?;
        let ts = ts_ms();
        let headers = self.signer.headers(&ts, method, path);
        self.transport.send(method, path, None, &headers, body)
    }

    /// GET /v1/orders/open — resting orders. The body is either a bare array
    /// or `{"orders": [...]}` (Python: `j if isinstance(j, list) else
    /// j.get("orders", [])`).
    ///
    /// PRE-EXISTING, NOT INTRODUCED HERE, and recorded because this function is
    /// now the sweep's only evidence on this venue: it reads ONE page and
    /// handles no cursor, while [`resp::PmPositions`] in the same crate models a
    /// `next_cursor` for the positions endpoint. If `/v1/orders/open` paginates
    /// the way positions does, a book wider than one page would report only its
    /// first page and `resting_order_ids` could answer "empty" over a later one
    /// — Kalshi's `listing` walks its cursor for exactly that reason. Nobody has
    /// captured a paginated response here either way. Left alone rather than
    /// guessed at: inventing a cursor parameter this endpoint may not accept is
    /// its own failure mode, on the halt path.
    ///
    /// The envelope's `orders` is REQUIRED — the same defect
    /// [`resp::KalshiOrdersPage`] carried, reached through the fallback instead
    /// of the struct. Python's `.get("orders", [])` really does default, and
    /// copying that here meant any json object that was not a list answered
    /// `Ok(vec![])`: a 200 error envelope became an EMPTY BOOK, which the sweep
    /// then accepted as proof. A body with no `orders` key is a body we cannot
    /// read, and this function's callers — `resting_order_ids` and
    /// `recover_place` — both treat "empty" as a licence to stop looking.
    ///
    /// [`Priority::Critical`] for the same reason as Kalshi's
    /// [`super::KalshiGateway::all_orders`]: its one caller is
    /// `resting_order_ids`, which is the only evidence `cancel_all_and_verify`
    /// accepts that a sweep worked. A refused read there is a halt that cannot
    /// prove itself clean. (Python agrees — `open_orders` there is
    /// `priority="critical"` too.)
    pub fn open_orders(&self) -> Result<Vec<resp::PmOrder>, VenueError> {
        let r = self.call(Priority::Critical, "GET", P_OPEN, None)?;
        if r.status != 200 {
            return Err(VenueError::Status {
                endpoint: "pmus open_orders",
                status: r.status,
                body: r.body,
            });
        }
        if let Ok(v) = serde_json::from_str::<Vec<resp::PmOrder>>(&r.body) {
            return Ok(v);
        }
        #[derive(serde::Deserialize)]
        struct Envelope {
            orders: Vec<resp::PmOrder>,
        }
        serde_json::from_str::<Envelope>(&r.body).map(|e| e.orders).map_err(|e| {
            // The RAW body, as `kalshi_created_order` already does for the same
            // reason: this is the one shape nobody has captured. An EMPTY BOOK
            // on either documented shape (`[]`, `{"orders":[]}`) parses above,
            // so reaching here means PM-US sent a third thing — and the only
            // record of what that third thing is, is this line. Guessing it
            // twice is what the defect above cost.
            VenueError::Parse {
                endpoint: "pmus:open_orders",
                detail: format!(
                    "{e} — body was: {}",
                    r.body.chars().take(600).collect::<String>()
                ),
            }
        })
    }

    /// POST /v1/order/preview — projected fills and fees. NEVER submits, so it
    /// is safe to call before a real place. This is the ONLY endpoint that
    /// wraps the order body in `{"request": ...}`; create takes it bare, and a
    /// mismatched wrapper answers with a misleading "Market not found".
    pub fn preview(&self, req: &PlaceRequest) -> Result<String, VenueError> {
        let body = wire::pmus_preview_body(wire::pmus_order_body(
            &req.market,
            req.side,
            &req.price,
            req.qty,
            req.post_only,
        ));
        let r = self.call(Priority::Background, "POST", "/v1/order/preview", Some(&body))?;
        if r.status >= 300 {
            return Err(VenueError::Status {
                endpoint: "pmus preview",
                status: r.status,
                body: r.body,
            });
        }
        Ok(r.body)
    }

    /// `order_status` tolerating the not-yet-visible window after a create.
    fn order_status_settled(&self, order_id: &str) -> Result<resp::PmOrder, VenueError> {
        self.settle.retry_404("pmus order_status", order_id, || self.order_status(order_id))
    }

    /// The single-order GET at a chosen priority. `order_status` is a
    /// BACKGROUND poll; the hedge-verification read is on the order path and
    /// must not be refusable by a token bucket (see
    /// [`VenueGateway::order_filled_qty`]). One body, so the two cannot drift.
    fn order_status_at(
        &self,
        priority: Priority,
        order_id: &str,
    ) -> Result<resp::PmOrder, VenueError> {
        let path = format!("/v1/order/{order_id}");
        let r = self.call(priority, "GET", &path, None)?;
        if r.status != 200 {
            return Err(VenueError::Status {
                endpoint: "pmus order_status",
                status: r.status,
                body: r.body,
            });
        }
        resp::pmus_order(&r.body)
    }
}

impl<T: Transport> VenueGateway for PmusGateway<T> {
    type Order = resp::PmOrder;
    type Balances = resp::PmBalances;
    type Positions = resp::PmPositions;

    /// POST /v1/orders with the BARE order body — see [`Self::preview`] for
    /// why the wrapper matters.
    fn place(&self, req: &PlaceRequest) -> Result<Self::Order, VenueError> {
        let body = wire::pmus_order_body(
            &req.market,
            req.side,
            &req.price,
            req.qty,
            req.post_only,
        );
        let r = self.call(Priority::Critical, "POST", P_CREATE, Some(&body))?;
        if r.status >= 300 {
            return Err(VenueError::Status {
                endpoint: "pmus place",
                status: r.status,
                body: r.body,
            });
        }
        resp::pmus_order(&r.body)
    }

    fn order_id(order: &Self::Order) -> String {
        order.id.clone()
    }

    fn terminal_filled_qty(&self, order_id: &str) -> Result<Option<i64>, VenueError> {
        let o = self.settle.retry_404("pmus terminal_filled_qty", order_id, || {
            self.order_status_at(Priority::Critical, order_id)
        })?;
        if matches!(o.state.as_deref(), Some("ORDER_STATE_FILLED" | "ORDER_STATE_CANCELED" | "ORDER_STATE_REJECTED" | "ORDER_STATE_EXPIRED")) {
            o.try_filled_qty().filter(|n| *n >= 0).map(Some).ok_or_else(|| VenueError::Parse {
                endpoint: "pmus terminal_filled_qty",
                detail: "terminal order omitted a readable cumulative fill count".into(),
            })
        } else {
            Ok(None)
        }
    }

    fn order_filled_qty(&self, order_id: &str) -> Result<i64, VenueError> {
        let o = self.settle.retry_404("pmus order_filled_qty", order_id, || {
            self.order_status_at(Priority::Critical, order_id)
        })?;
        o.try_filled_qty().ok_or_else(|| VenueError::Parse {
            endpoint: "pmus order_filled_qty",
            detail: format!(
                "order {order_id} answered 200 with no readable cumQuantity. Only a CREATE \
                 response omits it and this is a re-fetch, so this is a payload shape change — \
                 NOT evidence the order did not trade."
            ),
        })
    }

    fn order_fill(&self, order_id: &str) -> Result<Option<crate::resp::OrderFill>, VenueError> {
        let o = self.settle.retry_404("pmus order_fill", order_id, || {
            self.order_status_at(Priority::Critical, order_id)
        })?;
        Ok(match o.fill_state() {
            resp::PmFillState::Filled { cum_quantity, avg_px } => {
                Some(crate::resp::OrderFill::Average { qty: cum_quantity, avg_px })
            }
            // `avgPx=0-on-create` is a documented quirk, not a $0.00 fill.
            resp::PmFillState::NoFillData => None,
        })
    }

    /// POST /v1/order/{id}/cancel, with the marketSlug in the BODY.
    ///
    /// Three things differ from Kalshi and all three are deliberate:
    ///   * `market_slug` is REQUIRED. We do NOT self-resolve it via
    ///     open_orders — doing that on every reprice hammered the API into
    ///     429s.
    ///   * a non-2xx is an ERROR, never success. Kalshi's 404-means-already-
    ///     gone does NOT transfer: treating a failed PM cancel as success is
    ///     what caused stray-order accumulation.
    ///   * a [`CancelBy::ClientId`] target is REFUSED, locally. PM-US has no
    ///     client-order-id field on the wire ([`wire::pmus_order_body`] — and
    ///     the retired Python `_order_body` had none either), so there is
    ///     nothing on the venue to resolve our id against. Sending it anyway
    ///     would POST `/v1/order/m1/cancel`, which PM-US answers with <300 for
    ///     an id it has never issued — 11 such "successes" were logged on
    ///     2026-07-28 while every quote kept resting.
    fn cancel(&self, req: &CancelRequest) -> Result<(), VenueError> {
        let (oid, slug) = cancel_target(req)?;
        let path = format!("/v1/order/{oid}/cancel");
        let body = wire::pmus_cancel_body(slug);
        let r = self.call(Priority::Critical, "POST", &path, Some(&body))?;
        if r.status >= 300 {
            return Err(VenueError::Status {
                endpoint: "pmus cancel",
                status: r.status,
                body: r.body,
            });
        }
        Ok(())
    }

    /// The documented limit. The whole request spends ONE of the 25 a second
    /// this IP is allowed (measured 2026-12-12: 14 requests naming 280 orders in
    /// 3s, none refused).
    fn max_cancel_batch(&self) -> usize {
        20
    }

    /// POST /v1/orders/batched/cancel.
    ///
    /// The reply lists the ids back, "an echo of the input, not a confirmation".
    /// That is all [`Self::cancel`] gives either: PM-US answers 200 to a cancel
    /// of an order already dead. One malformed entry refuses the whole request.
    /// A reply that does not name every id is an error, so each is sent again.
    fn cancel_many(&self, reqs: &[CancelRequest]) -> Result<(), VenueError> {
        let orders = reqs.iter().map(cancel_target).collect::<Result<Vec<_>, _>>()?;
        let body = wire::pmus_cancel_many_body(&orders);
        let r = self.call(Priority::Critical, "POST", P_CANCEL_MANY, Some(&body))?;
        if r.status >= 300 {
            return Err(VenueError::Status {
                endpoint: "pmus cancel_many",
                status: r.status,
                body: r.body,
            });
        }
        let taken = resp::pmus_cancelled_ids(&r.body)?;
        match orders.iter().find(|(id, _)| !taken.iter().any(|t| t == id)) {
            Some((id, _)) => Err(VenueError::Parse {
                endpoint: "pmus cancel_many",
                detail: format!("the reply does not name {id}, one of {} sent", orders.len()),
            }),
            None => Ok(()),
        }
    }

    /// Find an order this process placed but could not read the answer for.
    ///
    /// PM-US HAS NO CLIENT ORDER ID ON THE WIRE. [`wire::pmus_order_body`] sends
    /// no such field and the retired Python `_order_body` sent none either, so
    /// unlike [`super::KalshiGateway::cancel_by_client_order_id`] there is no
    /// tag of ours on the venue to look ourselves up by. The only handle left is
    /// what the order LOOKS like on `/v1/orders/open`.
    ///
    /// That is a weak handle on a SHARED account, so the rule is deliberately
    /// narrow — an adopted order gets CANCELLED later, and cancelling another
    /// workstream's order is worse than the leak this recovers from
    /// (docs/venue-quirks.md §xv-graceful-shutdown-cancels-orders: "scope any
    /// sweep to orders this process owns"):
    ///   * same market slug and same quantity. Those are the fields an open
    ///     order carries that we also chose — there is no limit price on the row
    ///     at all, and `side` has only ever been captured live in one direction
    ///     (`ORDER_SIDE_SELL`), so matching on a guessed spelling would silently
    ///     never fire;
    ///   * NOT already `claimed` by this process. This is what stops the
    ///     recovery adopting one of our OWN earlier orders: the resting list
    ///     LAGS a write, so an order cancelled a moment ago is still on it, and
    ///     mapping a new order to that id would cancel the wrong one;
    ///   * and EXACTLY ONE candidate. Two indistinguishable orders is a refusal
    ///     with a name, never a coin flip.
    ///
    /// The matching rule is NOT the whole guard, and must not be asked to be:
    /// the caller may only reach here when the place's answer was LOST. Called
    /// on a place the venue REJECTED — a routine 400 for a post-only that would
    /// cross — nothing of ours is resting, so the single candidate it finds can
    /// only be somebody else's. `exec::place_answer_was_lost` is that gate.
    fn recover_place(
        &self,
        req: &PlaceRequest,
        claimed: &HashSet<String>,
    ) -> Result<Option<String>, VenueError> {
        let mut hits: Vec<String> = self
            .open_orders()?
            .into_iter()
            .filter(|o| {
                o.market_slug.as_deref() == Some(req.market.as_str())
                    && o.quantity == Some(req.qty)
                    && !claimed.contains(&o.id)
            })
            .map(|o| o.id)
            .collect();
        if hits.len() > 1 {
            return Err(VenueError::Status {
                endpoint: "pmus recover_place",
                status: 0,
                body: format!(
                    "{} unclaimed orders of {} contract(s) are resting on {} — none of them \
                     is distinguishable from the place whose response was lost, and this \
                     account is SHARED, so NONE is adopted: {}",
                    hits.len(),
                    req.qty,
                    req.market,
                    hits.join(" ")
                ),
            });
        }
        Ok(hits.pop())
    }

    /// GET /v1/order/{id} — authoritative. The create response omits fill data
    /// entirely, so this is the only way to learn cumQuantity/avgPx.
    fn order_status(&self, order_id: &str) -> Result<Self::Order, VenueError> {
        self.order_status_at(Priority::Background, order_id)
    }

    fn resting_order_ids(&self) -> Result<Vec<String>, VenueError> {
        Ok(self.open_orders()?.into_iter().map(|o| o.id).collect())
    }

    fn resting_filled_qtys(&self) -> Result<BTreeMap<String, Option<i64>>, VenueError> {
        Ok(self
            .open_orders()?
            .into_iter()
            .map(|o| {
                let cum = o.try_filled_qty();
                (o.id, cum)
            })
            .collect())
    }

    /// One idempotent call cancels every resting order (kill-switch sweep) —
    /// no pagination, unlike Kalshi.
    ///
    /// AND UNLIKE KALSHI IT IS STILL ACCOUNT-WIDE. `docs/venue-quirks.md`
    /// §`xv-graceful-shutdown-cancels-orders` asks for a sweep scoped to orders
    /// this stack owns and PM-US cannot answer it: the create body carries no
    /// tag of ours (§`pmus-no-client-order-id`), so nothing on the wire
    /// distinguishes our resting order from anybody else's — the same absence
    /// that forces [`Self::recover_place`] to match on market and size and to
    /// REFUSE when two rows are indistinguishable.
    ///
    /// The fields an open-orders row does carry (slug, quantity) are not
    /// ownership. Scoping a KILL SWEEP by them would leave a real order of ours
    /// resting whenever the guess missed, which is the failure this sweep is the
    /// last backstop against; the recovery path can afford that trade because it
    /// only ever ADOPTS an id, and a wrong guess there is caught by its
    /// single-candidate rule. So this stays wide, deliberately, and
    /// `--sweep-only`'s blast-radius banner names it as the one that is.
    fn cancel_all_open(&self) -> Result<(), VenueError> {
        let r = self.call(Priority::Critical, "POST", P_CANCEL_ALL, Some(&json_empty()))?;
        if r.status >= 300 {
            return Err(VenueError::Status {
                endpoint: "pmus cancel_all_open",
                status: r.status,
                body: r.body,
            });
        }
        Ok(())
    }

    /// M2 for PM-US: place ONE contract at 1c, confirm it rests, cancel it.
    /// `market` is the slug, which the cancel needs in its body.
    fn rehearse(&self, market: &str) -> Result<String, VenueError> {
        let placed = self.place(&PlaceRequest {
            market: market.to_string(),
            side: Side::Bid,
            price: "0.0100".into(),
            qty: 1,
            tif: Tif::Gtc,
            post_only: true,
            client_order_id: String::new(), // PM-US has no client order id
        })?;
        let oid = placed.id;

        // Every exit path below must cancel — same guarantee as Kalshi.
        let rested = match self.order_status_settled(&oid) {
            Ok(o) => {
                if o.filled_qty() > 0 {
                    Err(VenueError::Status {
                        endpoint: "pmus rehearse",
                        status: 0,
                        body: format!("order {oid} FILLED {} — not a rehearsal", o.filled_qty()),
                    })
                } else {
                    Ok(())
                }
            }
            Err(e) => Err(e),
        };

        let cancelled = self.cancel(&CancelRequest {
            by: CancelBy::VenueId(oid.clone()),
            market_slug: Some(market.to_string()),
        });

        match (rested, cancelled) {
            (Ok(()), Ok(())) => Ok(oid),
            (Err(e), Ok(())) => Err(e),
            (Ok(()), Err(c)) | (Err(_), Err(c)) => Err(VenueError::Status {
                endpoint: "pmus rehearse",
                status: 0,
                body: format!("order {oid} COULD NOT BE CANCELLED ({c}) — CHECK THE VENUE"),
            }),
        }
    }

    fn balances(&self) -> Result<Self::Balances, VenueError> {
        let r = self.call(Priority::Background, "GET", P_BALANCES, None)?;
        if r.status != 200 {
            return Err(VenueError::Status {
                endpoint: "pmus balances",
                status: r.status,
                body: r.body,
            });
        }
        resp::pmus_balances(&r.body)
    }

    fn positions(&self) -> Result<Self::Positions, VenueError> {
        let r = self.call(Priority::Background, "GET", P_POSITIONS, None)?;
        if r.status != 200 {
            return Err(VenueError::Status {
                endpoint: "pmus positions",
                status: r.status,
                body: r.body,
            });
        }
        resp::pmus_positions(&r.body)
    }

    /// Slug -> signed contract count, with the two guards the raw endpoint
    /// needs and [`Self::positions`] deliberately does not apply.
    ///
    /// EMPTY IS AN ERROR, not an empty map. `GET /v1/portfolio/positions`
    /// transiently serves an EMPTY positions map while positions are actually
    /// held (`docs/venue-quirks.md` §`pmus-positions-empty-glitch`, seen 4x on
    /// 2026-07-22), and the documented failure is not hypothetical: it "painted
    /// false NAKED alerts". This is the same call Python makes and the same
    /// answer Python gives — `PmusSession.get_positions` raises unless
    /// `allow_empty`, precisely so its callers' retry loops re-fetch instead of
    /// trusting the snapshot. The cost is that a genuinely FLAT PM-US account
    /// cannot be expressed here; that is Python's trade too, and it is the safe
    /// direction, since the caller of a naked-leg reconciliation reads "no
    /// positions" as "every leg on the other venue is unhedged".
    ///
    /// A TRUNCATED read is an error for the same reason (`nextCursor` set, or
    /// `eof` explicitly false). Missing slugs read as zero, and this endpoint is
    /// documented to serve PARTIAL sets during platform incidents
    /// (§`pmus-positions-partial-stale-sticky`). Nothing here follows the
    /// cursor: no read this stack has taken has come back with one, so a walk
    /// would be untested code on a money path — refusing says so out loud
    /// instead of guessing at the paging contract.
    ///
    /// What is NOT handled here, because it cannot be: the STICKY hours-stale
    /// snapshot from that same quirk. A server-side cache survives back-to-back
    /// reads, so no guard inside one read — and no consensus across two of them
    /// — can see it. That one belongs to the caller and needs separated reads;
    /// see `arb-trader`'s `positions::Recon`.
    fn net_positions(&self) -> Result<BTreeMap<String, f64>, VenueError> {
        let p = self.positions()?;
        if p.next_cursor.as_deref().map(|c| !c.is_empty()).unwrap_or(false)
            || p.eof == Some(false)
        {
            return Err(VenueError::Status {
                endpoint: "pmus positions",
                status: 0,
                body: "the position map is TRUNCATED (nextCursor/eof); refusing to return a \
                       partial map, whose missing slugs a caller cannot tell from a flat account"
                    .into(),
            });
        }
        if p.positions.is_empty() {
            return Err(VenueError::Status {
                endpoint: "pmus positions",
                status: 0,
                body: "EMPTY positions map — the pmus-positions-empty-glitch read. Refusing \
                       rather than reporting a flat account; retry."
                    .into(),
            });
        }
        let mut out: BTreeMap<String, f64> = BTreeMap::new();
        for (slug, v) in p.positions {
            // `netPosition` is REQUIRED in the wire shape, so unlike Kalshi's
            // optional `position_fp` there is no absent case to default — only
            // a present one that must not be folded to 0.
            let q = v.net_position.trim().parse::<f64>().map_err(|_| VenueError::Parse {
                endpoint: "pmus positions",
                detail: format!("{slug}: netPosition {:?} is not a number", v.net_position),
            })?;
            out.insert(slug, q);
        }
        Ok(out)
    }

    /// `buyingPower`, and NEVER `currentBalance`.
    ///
    /// THE DOUBLE-COUNT TRAP. `currentBalance = buyingPower +
    /// marginRequirement` (quirk `pmus-margin-is-one-dollar-per-short`; live on
    /// 2026-08-14, 653.15805 = 329.29805 + 323.86), and `marginRequirement` is
    /// $1.00 per short contract that the position's own cost basis already
    /// carries. Spending against `currentBalance` counts that collateral twice
    /// — the bug the 2026-08-14 accounting audit found. [`resp::PmBalance`]
    /// does not deserialize the other two fields at all, which is what keeps
    /// the wrong one out of reach here; `arb-ledger` has its own `Balances`
    /// type that DOES carry all three, and it is the books' importer, not this.
    ///
    /// NO ROWS is an error, never "$0", by [`VenueGateway::net_positions`]'
    /// rule: an empty answer is an affirmative claim about the account, and
    /// this one reads as "this venue can buy nothing", which closes every
    /// basket with a leg on it.
    fn account_capital(&self) -> Result<super::capital::AccountCapital, VenueError> {
        let b = self.call(Priority::Background, "GET", P_BALANCES, None)?;
        if b.status != 200 { return Err(VenueError::Status {endpoint:"pmus capital",status:b.status,body:b.body}); }
        let p = self.call(Priority::Background, "GET", P_POSITIONS, None)?;
        if p.status != 200 { return Err(VenueError::Status {endpoint:"pmus capital positions",status:p.status,body:p.body}); }
        super::capital::pmus(&b.body,&p.body)
    }
    fn spendable_cash(&self) -> Result<String, VenueError> {
        match self.balances()?.balances.into_iter().next() {
            Some(b) => Ok(b.buying_power),
            None => Err(VenueError::Status {
                endpoint: "pmus balances",
                status: 0,
                body: "EMPTY balances array — refusing to report $0 spendable, which a cash \
                       gate cannot tell from an account with no money in it."
                    .into(),
            }),
        }
    }
}

/// The venue order id and slug a PM-US cancel needs, or the local refusal of one
/// PM-US could not resolve — see [`PmusGateway::cancel`].
fn cancel_target(req: &CancelRequest) -> Result<(&str, &str), VenueError> {
    let CancelBy::VenueId(oid) = &req.by else {
        return Err(VenueError::MissingField {
            endpoint: "pmus cancel",
            field: "venue order id (PM-US cannot resolve a client_order_id)".into(),
        });
    };
    if oid.is_empty() {
        return Err(VenueError::MissingField {
            endpoint: "pmus cancel",
            field: "venue order id".into(),
        });
    }
    let Some(slug) = req.market_slug.as_deref() else {
        return Err(VenueError::MissingField {
            endpoint: "pmus cancel",
            field: "market_slug".into(),
        });
    };
    Ok((oid, slug))
}

fn json_empty() -> Value {
    serde_json::json!({})
}
