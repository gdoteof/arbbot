//! The M2 gate (docs/migration-plan.md): the venue-quirk tests the first live
//! venue-write must pass BEFORE it is fired at a real account.
//!
//! Every request is captured, so these assert on what actually went on the
//! wire — path, query, signed message, body, method — not on what the code
//! meant to send. The fixtures are the shapes the Python gateway recorded from
//! the live venue (tests/test_venue_contracts.py, now retired with the Python
//! trader).

use arb_venue::gateway::{
    CancelBy, CancelRequest, KalshiGateway, PlaceRequest, Side, Tif, VenueGateway,
};
use arb_venue::ratelimit::RateLimiter;
use arb_venue::transport::{Response, Transport};
use arb_venue::{KalshiSigner, VenueError};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::Mutex;

#[derive(Debug, Clone)]
struct Sent {
    method: String,
    path: String,
    query: Option<String>,
    body: Option<Value>,
    headers: Vec<(String, String)>,
}

/// Canned (status, body) per call, in order; records every request.
struct MockTransport {
    replies: Mutex<Vec<(u16, String)>>,
    sent: Mutex<Vec<Sent>>,
}

impl MockTransport {
    fn new(replies: Vec<(u16, &str)>) -> Self {
        Self {
            replies: Mutex::new(
                replies.into_iter().map(|(s, b)| (s, b.to_string())).collect(),
            ),
            sent: Mutex::new(Vec::new()),
        }
    }
    fn sent(&self) -> Vec<Sent> {
        self.sent.lock().unwrap().clone()
    }
}

impl Transport for MockTransport {
    fn send(
        &self,
        method: &str,
        path: &str,
        query: Option<&str>,
        headers: &[(&'static str, String)],
        body: Option<&Value>,
    ) -> Result<Response, VenueError> {
        self.sent.lock().unwrap().push(Sent {
            method: method.to_string(),
            path: path.to_string(),
            query: query.map(|q| q.to_string()),
            body: body.cloned(),
            headers: headers.iter().map(|(k, v)| (k.to_string(), v.clone())).collect(),
        });
        let mut r = self.replies.lock().unwrap();
        if r.is_empty() {
            panic!("MockTransport: unexpected extra request {method} {path}");
        }
        let (status, body) = r.remove(0);
        Ok(Response { status, body })
    }
}

fn signer() -> KalshiSigner {
    let v: Value =
        serde_json::from_str(include_str!("fixtures/venue/sigs.json")).unwrap();
    KalshiSigner::from_pkcs8_pem(
        v["kalshi"]["api_key_id"].as_str().unwrap(),
        v["kalshi"]["private_key_pkcs8_pem"].as_str().unwrap(),
    )
    .unwrap()
}

fn gw(replies: Vec<(u16, &str)>) -> KalshiGateway<MockTransport> {
    KalshiGateway::with_transport(
        signer(),
        RateLimiter::from_per_minute(600.0, 0),
        MockTransport::new(replies),
    )
    .with_settle(std::time::Duration::ZERO, 1)
}

const ORDER_RESTING: &str = r#"{"order":{"order_id":"o-1","status":"resting","ticker":"KXTEST","side":"yes","action":"buy"}}"#;

/// A list row CARRYING `client_order_id` — and the tag's presence here is
/// **UNVERIFIED**, deliberately labelled so rather than folded into the
/// recorded fixtures above.
///
/// No capture in this repo shows Kalshi echoing the tag on a LIST row. The only
/// live-provenance list shape on record — `tests/test_venue_contracts.py`
/// `_order()`, "shape from live GET /portfolio/orders rows (2026-07-21)" — does
/// NOT carry it, and `find_ours`, the one production reader, has never fired on
/// the armed unit. The scoped sweep needs this shape to exist; `Book::echoes_tags`
/// is the runtime check for whether it does, and these tests must not be read as
/// evidence that it does.
fn tagged(oid: &str, status: &str, coid: &str) -> String {
    format!(
        r#"{{"order_id":"{oid}","status":"{status}","ticker":"KXTIME-26-ZOH","side":"yes","action":"buy","fill_count_fp":"0.00","client_order_id":"{coid}"}}"#
    )
}

fn page(rows: &[String]) -> String {
    format!(r#"{{"orders":[{}],"cursor":null}}"#, rows.join(","))
}

fn place_req() -> PlaceRequest {
    PlaceRequest {
        market: "KXTEST".into(),
        side: Side::Bid,
        price: "0.0100".into(),
        qty: 1,
        tif: Tif::Gtc,
        post_only: true,
        client_order_id: "c-1".into(),
    }
}

// ---------------------------------------------------------------- quirks ---

/// K2, the one that fails closed as a mystery 401: the signed message is
/// `ts + METHOD + path` with NO query string, even when the URL carries one.
#[test]
fn the_signature_covers_the_path_and_never_the_query() {
    let g = gw(vec![(200, r#"{"orders":[],"cursor":null}"#)]);
    g.all_orders().unwrap();
    let s = &g.transport.sent()[0];
    assert_eq!(s.path, "/trade-api/v2/portfolio/orders");
    assert_eq!(s.query.as_deref(), Some("limit=1000"), "query rides the URL");

    let ts = s.headers.iter().find(|(k, _)| k == "KALSHI-ACCESS-TIMESTAMP").unwrap().1.clone();
    let sig = s.headers.iter().find(|(k, _)| k == "KALSHI-ACCESS-SIGNATURE").unwrap().1.clone();
    let v: Value = serde_json::from_str(include_str!("fixtures/venue/sigs.json")).unwrap();
    let verifier = arb_venue::KalshiVerifier::from_public_key_pem(
        v["kalshi"]["public_key_spki_pem"].as_str().unwrap(),
    )
    .unwrap();
    use base64::Engine;
    let raw = base64::engine::general_purpose::STANDARD.decode(&sig).unwrap();
    assert!(
        verifier.verify(&ts, "GET", "/trade-api/v2/portfolio/orders", &raw),
        "signature must cover the bare path"
    );
    assert!(
        !verifier.verify(&ts, "GET", "/trade-api/v2/portfolio/orders?limit=1000", &raw),
        "signing the query would be a 401 in production"
    );
}

/// Create moved to /portfolio/events/orders — the legacy POST /portfolio/orders
/// now 410s, so a wrong path here is a hard outage of the order path.
#[test]
fn place_posts_to_the_events_orders_path_with_the_v2_body() {
    let g = gw(vec![(201, ORDER_RESTING)]);
    let o = g.place(&place_req()).unwrap();
    assert_eq!(o.order_id, "o-1");
    let s = &g.transport.sent()[0];
    assert_eq!(s.method, "POST");
    assert_eq!(s.path, "/trade-api/v2/portfolio/events/orders");
    let b = s.body.as_ref().unwrap();
    assert_eq!(b["ticker"], "KXTEST");
    assert_eq!(b["count"], "1.00", "count is a 2dp STRING, not an int");
    assert_eq!(b["price"], "0.0100");
    assert_eq!(b["post_only"], true);
    assert_eq!(b["time_in_force"], "good_till_canceled");
}

/// K5: a post_only order that would cross is rejected with a 400. It must
/// surface — a crossing post_only means our book view was wrong, and
/// swallowing it would silently turn a maker into a taker.
#[test]
fn a_crossing_post_only_400_is_surfaced_not_swallowed() {
    let g = gw(vec![(400, r#"{"error":{"code":"post_only_would_cross"}}"#)]);
    match g.place(&place_req()) {
        Err(VenueError::Status { status, endpoint, .. }) => {
            assert_eq!(status, 400);
            assert_eq!(endpoint, "kalshi place");
        }
        other => panic!("expected a surfaced 400, got {other:?}"),
    }
}

/// K4: 404 on cancel means the order is already gone, which is exactly what
/// cancel wanted. Treating it as an error orphans resting orders on retry.
/// Sound ONLY for a venue id — see `a_client_id_absent_from_the_account_is_not_a_cancel`.
#[test]
fn cancel_treats_404_as_success() {
    let g = gw(vec![(404, r#"{"error":"order not found"}"#)]);
    g.cancel(&CancelRequest { by: CancelBy::VenueId("o-1".into()), market_slug: None })
        .expect("404 on cancel is success");
    let s = &g.transport.sent()[0];
    assert_eq!(s.method, "DELETE");
    assert_eq!(s.path, "/trade-api/v2/portfolio/events/orders/o-1");
}

/// ...but a real failure is still a failure.
#[test]
fn cancel_still_fails_on_a_server_error() {
    let g = gw(vec![(500, "boom")]);
    assert!(matches!(
        g.cancel(&CancelRequest { by: CancelBy::VenueId("o-1".into()), market_slug: None }),
        Err(VenueError::Status { status: 500, .. })
    ));
}

// ------------------------------------------- cancelling the RIGHT order ---
//
// Until 2026-07-28 every per-order cancel this stack sent carried OUR
// client_order_id (`m1785257819045`) in the path. Kalshi answered 404, K4 above
// mapped that to success, and the order kept resting. `CancelBy` makes the two
// id namespaces distinct so a caller has to say which one it has.

/// A client-id cancel resolves through the venue's OWN order list and then
/// deletes the venue's id — never our own.
#[test]
fn a_client_id_cancel_is_resolved_to_the_venues_own_order_id() {
    let page = r#"{"orders":[
        {"order_id":"someone-else","status":"resting","client_order_id":"m999"},
        {"order_id":"66e1c799-507b","status":"resting","client_order_id":"m1785257819045"}
    ],"cursor":null}"#;
    let g = gw(vec![(200, page), (200, "{}")]);
    g.cancel(&CancelRequest {
        by: CancelBy::ClientId("m1785257819045".into()),
        market_slug: None,
    })
    .expect("a resolvable client id must cancel");

    let sent = g.transport.sent();
    assert_eq!(sent.len(), 2, "one list read, one DELETE");
    assert_eq!(sent[1].method, "DELETE");
    assert_eq!(
        sent[1].path, "/trade-api/v2/portfolio/events/orders/66e1c799-507b",
        "the VENUE's id — addressing our own m… id is the 2026-07-28 phantom cancel"
    );
}

/// THE finding, in one assertion: our order id must never appear in a cancel
/// path. A `VenueId` is the only thing that ever reaches the URL.
#[test]
fn our_own_order_id_never_appears_in_a_cancel_url() {
    let page = r#"{"orders":[{"order_id":"venue-abc","status":"resting","client_order_id":"m1"}],"cursor":null}"#;
    let g = gw(vec![(200, page), (200, "{}")]);
    g.cancel(&CancelRequest { by: CancelBy::ClientId("m1".into()), market_slug: None }).unwrap();
    for s in g.transport.sent() {
        assert!(
            !s.path.ends_with("/m1"),
            "a cancel addressed with our client_order_id reached the wire: {}",
            s.path
        );
    }
}

/// An order the account has never seen must NOT read as a successful cancel.
/// The order list lags a write (see `a_404_on_a_freshly_created_order_...`), so
/// "absent" can mean "not visible yet" just as easily as "never accepted" — and
/// either way nothing was cancelled. This is the case K4's 404 rule used to
/// swallow.
///
/// The message is deliberately plain rather than an alarm: the commonest cause
/// is a place the venue REJECTED, where there was never anything here to cancel.
#[test]
fn a_client_id_absent_from_the_account_is_not_a_cancel() {
    let g = gw(vec![(200, r#"{"orders":[],"cursor":null}"#)]);
    match g.cancel(&CancelRequest { by: CancelBy::ClientId("m1".into()), market_slug: None }) {
        Err(VenueError::Status { endpoint: "kalshi cancel", body, .. }) => {
            assert!(body.contains("nothing cancelled"), "{body}");
            assert!(body.contains("m1"), "the id must be in the error: {body}");
            assert!(
                body.to_uppercase() != body,
                "a routine, expected outcome must not be shouted: {body}"
            );
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert_eq!(g.transport.sent().len(), 1, "no DELETE may be sent");
}

/// ...but an order that IS on the account and already finished is a real
/// "already gone", which is the outcome cancel wanted. Distinguishing this from
/// the case above is the whole point.
#[test]
fn a_client_id_whose_order_is_already_finished_is_success() {
    for status in ["canceled", "executed"] {
        let page = format!(
            r#"{{"orders":[{{"order_id":"v-1","status":"{status}","client_order_id":"m1"}}],"cursor":null}}"#
        );
        let g = gw(vec![(200, &page)]);
        g.cancel(&CancelRequest { by: CancelBy::ClientId("m1".into()), market_slug: None })
            .unwrap_or_else(|e| panic!("{status} is already gone, not an error: {e}"));
        assert_eq!(g.transport.sent().len(), 1, "nothing to DELETE");
    }
}

/// An empty id would DELETE the collection path. Refuse locally.
#[test]
fn an_empty_order_id_never_reaches_the_wire() {
    let g = gw(vec![]);
    assert!(matches!(
        g.cancel(&CancelRequest { by: CancelBy::VenueId(String::new()), market_slug: None }),
        Err(VenueError::MissingField { endpoint: "kalshi cancel", .. })
    ));
    assert!(g.transport.sent().is_empty());
}

/// K1: /portfolio/orders is the order HISTORY behind a cursor — two days of
/// cancelled quotes, 49 pages on 2026-12-27 — so the sweep asks for the resting
/// orders with `status=resting` and does not walk it. An older resting order,
/// one the newest page does not reach, is still cancelled: missing it is
/// naked-leg risk.
///
/// The rows are the RECORDED shape (`tests/test_venue_contracts.py::_order`,
/// live 2026-07-21) and carry no `client_order_id`, so this drives the
/// `--sweep-unscoped` path: on that shape a SCOPED sweep can attribute nothing
/// and refuses, which is its own test below. Which orders are read is what K1
/// is about and it is identical either way.
#[test]
fn cancel_all_open_asks_for_the_resting_orders_and_does_not_walk_the_history() {
    let newest = r#"{"orders":[{"order_id":"a","status":"resting"},{"order_id":"b","status":"canceled"}],"cursor":"CUR"}"#;
    let resting = r#"{"orders":[{"order_id":"a","status":"resting"},{"order_id":"d","status":"resting"}],"cursor":null}"#;
    let g = gw(vec![(200, newest), (200, resting), (200, "{}"), (200, "{}")])
        .with_unscoped_sweep(true);
    g.cancel_all_open().unwrap();

    let sent = g.transport.sent();
    assert_eq!(sent[0].query.as_deref(), Some("limit=1000"));
    assert_eq!(
        sent[1].query.as_deref(),
        Some("limit=1000&status=resting"),
        "the resting orders, not the next page of the history"
    );
    let cancelled: Vec<&str> = sent[2..].iter().map(|s| s.path.as_str()).collect();
    assert_eq!(
        cancelled,
        vec![
            "/trade-api/v2/portfolio/events/orders/a",
            "/trade-api/v2/portfolio/events/orders/d",
        ],
        "every RESTING order, the one behind the newest page included"
    );
}

/// The newest page of the history checks the filter. An order that page shows
/// resting, that `status=resting` leaves out, and that is STILL resting when
/// asked about by id means the filter cannot say the book is clean — so the
/// whole history is walked, and the order is cancelled.
#[test]
fn a_resting_order_the_filter_leaves_out_sends_the_sweep_back_to_the_whole_history() {
    let newest = format!(r#"{{"orders":[{}],"cursor":"H"}}"#, tagged("x", "resting", "m1"));
    let nothing = r#"{"orders":[],"cursor":null}"#;
    let still = r#"{"order":{"order_id":"x","status":"resting","ticker":"KXTEST","side":"yes","action":"buy"}}"#;
    let walk1 = format!(r#"{{"orders":[{}],"cursor":"W"}}"#, tagged("x", "resting", "m1"));
    let walk2 = page(&[tagged("older", "canceled", "m0")]);
    let g = gw(vec![
        (200, &newest),
        (200, nothing),
        (200, still),
        (200, &walk1),
        (200, &walk2),
        (200, "{}"),
    ]);
    g.cancel_all_open().unwrap();

    let sent = g.transport.sent();
    assert_eq!(sent[2].path, "/trade-api/v2/portfolio/orders/x", "asked about by id first");
    assert_eq!(sent[3].query.as_deref(), Some("limit=1000"), "then the unfiltered walk");
    assert_eq!(sent[4].query.as_deref(), Some("limit=1000&cursor=W"));
    assert_eq!(sent[5].path, "/trade-api/v2/portfolio/events/orders/x", "and it is cancelled");
}

/// ...but an order that FINISHED between the two reads is not the filter's
/// doing. Its own status settles it, and nothing is walked.
#[test]
fn an_order_that_finished_between_the_two_reads_does_not_cost_a_walk() {
    let newest = format!(r#"{{"orders":[{}],"cursor":"H"}}"#, tagged("x", "resting", "m1"));
    let nothing = r#"{"orders":[],"cursor":null}"#;
    let gone = r#"{"order":{"order_id":"x","status":"canceled","ticker":"KXTEST","side":"yes","action":"buy"}}"#;
    let g = gw(vec![(200, &newest), (200, nothing), (200, gone)]);
    assert!(g.resting_order_ids().unwrap().is_empty());
    assert_eq!(g.transport.sent().len(), 3, "two list reads and the one status read");
}

/// When the resting orders cannot be read at all, the page already in hand is
/// still acted on — what it shows resting is cancelled — and neither half
/// reports a complete list.
#[test]
fn a_failed_read_of_the_resting_orders_cancels_what_the_newest_page_shows_and_proves_nothing() {
    let newest = format!(r#"{{"orders":[{}],"cursor":"H"}}"#, tagged("ours", "resting", "m1"));
    let refused = r#"{"error":{"code":"too_many_requests","message":"too many requests"}}"#;

    let g = gw(vec![(200, &newest), (429, refused), (200, "{}")]);
    let err = g.cancel_all_open().expect_err("a list that was not read is not a finished sweep");
    assert!(format!("{err}").contains("resting orders could not be read"), "{err}");
    let sent = g.transport.sent();
    assert_eq!(sent.len(), 3, "two list reads and the cancel: {sent:?}");
    assert_eq!(sent[2].path, "/trade-api/v2/portfolio/events/orders/ours");

    let g = gw(vec![(200, &newest), (429, refused)]);
    assert!(g.resting_order_ids().is_err(), "and nothing is proven clean");
}

/// The history page is also where the scope's premise is shown: with nothing of
/// ours resting, a finished row there still proves the list echoes the tag, so
/// an order placed by hand does not stop the sweep.
#[test]
fn a_tag_on_the_newest_page_of_history_is_enough_when_no_resting_order_carries_one() {
    let newest = format!(r#"{{"orders":[{}],"cursor":"H"}}"#, tagged("done", "canceled", "m1"));
    let by_hand = r#"{"orders":[{"order_id":"hand","status":"resting"}],"cursor":null}"#;
    let g = gw(vec![(200, &newest), (200, by_hand)]);
    assert!(g.resting_order_ids().unwrap().is_empty(), "not ours, and not a refusal");
}

// ------------------------------------------ an unreadable list is not empty ---

/// A 200 whose body has no top-level `orders` is a body we could not READ, and
/// the one answer it must never give is "the book is empty".
///
/// `KalshiOrdersPage` defaulted every field, so any json object deserialized:
/// an error envelope served with 200 became `Ok(vec![])`, `cancel_all_open`
/// cancelled nothing and returned `Ok(())`, and `resting_order_ids` handed the
/// sweep the empty list it accepts as PROOF. Latent — neither venue has been
/// seen serving such a body — but this is the one place a wrong default is an
/// affirmative claim rather than a missing value.
#[test]
fn a_200_with_no_orders_key_is_unreadable_not_an_empty_book() {
    for body in [
        r#"{"error":{"code":"internal_error","message":"try again"}}"#,
        r#"{"data":{"orders":[]}}"#, // a re-nesting: `orders` is not top-level
        "{}",
    ] {
        match gw(vec![(200, body)]).all_orders() {
            Err(VenueError::MissingField { endpoint: "kalshi:orders", field }) => {
                assert_eq!(field, "orders", "{body}")
            }
            other => panic!("{body} must be unreadable, got {other:?}"),
        }
        assert!(
            gw(vec![(200, body)]).resting_order_ids().is_err(),
            "the sweep's PROOF read must fail too, not answer `empty`: {body}"
        );
        assert!(
            gw(vec![(200, body)]).cancel_all_open().is_err(),
            "a sweep over a book it never read must not return Ok: {body}"
        );
    }
}

// -------------------------------------------------- whose orders these are ---

/// THE scope rule (docs/venue-quirks.md §xv-graceful-shutdown-cancels-orders:
/// "scope any sweep to orders this process owns"). `arbbot-hedge.timer` places
/// real orders under this same primary Kalshi key every 5 minutes, and the
/// sweep — which runs on every armed start, every kill and every shutdown —
/// cancelled every resting order on the account regardless of whose it was.
///
/// The other workstream's order must also stay OUT of the proof, or a sweep
/// could never come back clean while that timer holds a quote.
#[test]
fn the_sweep_cancels_this_stacks_orders_and_leaves_another_workstreams_alone() {
    // the Python gateway tags every order `uuid.uuid4().hex` — 32 hex chars.
    let p = page(&[
        tagged("theirs", "resting", "9f1c4b7e2a6d40518c3b9e0f7a2d5c81"),
        tagged("ours", "resting", "m1785257819045"),
    ]);
    let g = gw(vec![(200, &p), (200, "{}")]);
    g.cancel_all_open().unwrap();
    let sent = g.transport.sent();
    assert_eq!(sent.len(), 2, "one list read, ONE cancel: {sent:?}");
    assert_eq!(
        sent[1].path, "/trade-api/v2/portfolio/events/orders/ours",
        "the other workstream's order must never reach a cancel"
    );

    let g = gw(vec![(200, &p)]);
    assert_eq!(
        g.resting_order_ids().unwrap(),
        vec!["ours"],
        "and it must not count against a proof this sweep cannot act on"
    );
}

// ---------------------------------------- the premise, checked not assumed ---

/// THE BLOCKING REVIEW FINDING. Every scoping decision above is void if the
/// order list does not echo `client_order_id`, and NOTHING in this repo shows
/// that it does — the only live-provenance list row on record does not carry
/// the field.
///
/// So a history in which not one row carries a tag is treated as what it is:
/// the signature of that premise being FALSE. Cancelling everything anyway is
/// the shared-account failure this change exists to stop; answering "clean" is
/// the defect the other half exists to stop. It refuses, says which, and names
/// the flag that overrides it.
///
/// Without this check the same list would have made `cancel_all_open` a no-op
/// that returned `Ok(())` — silently worse than the account-wide sweep it
/// replaced, because the engine would ALSO have refused to arm with no idea why.
#[test]
fn a_list_that_echoes_no_tags_at_all_is_a_named_refusal_not_a_silent_no_op() {
    // the RECORDED shape: resting and finished rows, none tagged.
    let p = r#"{"orders":[
        {"order_id":"r1","status":"resting","ticker":"KXTIME-26-ZOH","side":"yes","action":"buy","fill_count_fp":"0.00"},
        {"order_id":"x1","status":"executed","ticker":"KXTIME-26-ZOH","side":"yes","action":"buy","fill_count_fp":"5.00"}
    ],"cursor":null}"#;
    for r in [gw(vec![(200, p)]).cancel_all_open(), gw(vec![(200, p)]).resting_order_ids().map(|_| ())]
    {
        match r {
            Err(VenueError::Status { endpoint: "kalshi orders", body, .. }) => {
                assert!(body.contains("not one of 2 order(s)"), "{body}");
                assert!(body.contains("--sweep-unscoped"), "names the way out: {body}");
            }
            other => panic!("a non-echoing list must refuse, got {other:?}"),
        }
    }
    // and nothing was cancelled on the way to that refusal
    let g = gw(vec![(200, p)]);
    let _ = g.cancel_all_open();
    assert_eq!(g.transport.sent().len(), 1, "the list read and nothing else");
}

/// THE TRAILING-PAGE CASE. `orders` is required so a FIRST page without it
/// cannot read as "the book is empty". A CONTINUATION page is a different
/// question — page 1 already proved the list readable and already carries real
/// rows — so a final `{"cursor":""}` with `orders` omitted ends the walk
/// instead of hard-failing the whole sweep on a shape nobody has captured.
///
/// But a truncated walk must never read as a complete one: the page we did not
/// see could hold a resting order of ours. So the cancel goes out over what WAS
/// read — and then BOTH halves report the truncation.
///
/// The cancel reporting it is not cosmetic, and the first cut got it wrong.
/// `Ok(())` here sets `cancel_accepted` in the sweep, and with every proof read
/// erroring, `orders_seen` stays false and the whole failure comes out
/// `is_only_unconfirmed()` — which ARMS. See
/// `sink::tests::a_truncated_cursor_walk_does_not_come_out_as_merely_unconfirmed`
/// for the sweep-level verdict this protects.
#[test]
fn a_continuation_page_that_cannot_be_read_ends_the_walk_without_proving_anything() {
    let p1 = format!(
        r#"{{"orders":[{}],"cursor":"CUR"}}"#,
        tagged("ours", "resting", "m1785257819045")
    );
    // the trailing page, with `orders` omitted entirely
    let p2 = r#"{"cursor":""}"#;

    // the newest page of the history, with more behind it
    let newest = format!(r#"{{"orders":[{}],"cursor":"H"}}"#, tagged("done", "canceled", "m0"));

    // the cancel still happens for everything page 1 showed...
    let g = gw(vec![(200, &newest), (200, &p1), (200, p2), (200, "{}")]);
    let err = g.cancel_all_open().expect_err("a truncated walk must not report success");
    assert!(format!("{err}").contains("cursor walk stopped"), "{err}");
    let sent = g.transport.sent();
    assert_eq!(sent.len(), 4, "three page reads and the cancel: {sent:?}");
    assert_eq!(
        sent[3].path, "/trade-api/v2/portfolio/events/orders/ours",
        "...the rows we DID read are still cancelled before it reports"
    );

    // ...but nothing is proven over a list that was cut short
    let g = gw(vec![(200, &newest), (200, &p1), (200, p2)]);
    match g.resting_order_ids() {
        Err(VenueError::Parse { endpoint: "kalshi:orders", detail }) => {
            assert!(detail.contains("cursor walk stopped"), "{detail}");
            assert!(detail.contains(r#"{"cursor":""}"#), "carries the raw body: {detail}");
        }
        other => panic!("a truncated walk cannot prove a book clean, got {other:?}"),
    }
}

/// A PREFIX of the account cannot answer "not on the account at all".
///
/// `all_orders` discards `cut_short` — an artifact of this change's refactor —
/// so a client-id lookup over a truncated walk reported `Ours::Absent`, and the
/// caller then diagnoses it as "the place may have been rejected, or the order
/// list has not caught up" about an order that is simply on a page nobody read.
/// Wrong diagnosis, stated confidently, on the recovery path for an order whose
/// id we never learned.
///
/// Finding it despite the truncation is still an answer, so only the not-found
/// arm changes.
#[test]
fn a_client_id_not_found_in_a_truncated_walk_is_not_reported_absent() {
    let p1 = format!(
        r#"{{"orders":[{}],"cursor":"CUR"}}"#,
        tagged("other", "resting", "m1")
    );
    let p2 = r#"{"cursor":""}"#;

    // not found in the prefix — must NOT read as "absent from the account"
    let g = gw(vec![(200, &p1), (200, p2)]);
    match g.cancel_by_client_order_id("m1785257819045") {
        Err(VenueError::Parse { endpoint: "kalshi:orders", detail }) => {
            assert!(detail.contains("cursor walk stopped"), "{detail}");
        }
        other => panic!("a prefix cannot prove absence, got {other:?}"),
    }

    // ...but a hit inside the prefix is still a hit, truncation or not.
    let p1b = format!(
        r#"{{"orders":[{}],"cursor":"CUR"}}"#,
        tagged("found", "resting", "m1785257819045")
    );
    let g = gw(vec![(200, &p1b), (200, p2), (200, "{}")]);
    assert_eq!(
        g.cancel_by_client_order_id("m1785257819045").unwrap().as_deref(),
        Some("found"),
        "the prefix that CONTAINS the order tells the truth about it"
    );
}

/// ...and the FIRST page keeps the hard error, or the whole of defect A is back:
/// with nothing read at all, "no orders key" would be indistinguishable from an
/// empty book.
#[test]
fn the_first_page_still_hard_errors_when_it_carries_no_orders_key() {
    let g = gw(vec![(200, r#"{"cursor":""}"#)]);
    assert!(matches!(
        g.resting_order_ids(),
        Err(VenueError::MissingField { endpoint: "kalshi:orders", .. })
    ));
}

/// ONE tag anywhere in the history — even on a finished row, even somebody
/// else's — proves the field survives the round trip, and that is all the
/// premise needs. History is where to look because it is never empty on this
/// account and both stacks have always sent the field.
#[test]
fn one_tag_anywhere_in_the_history_is_enough_to_trust_the_scope() {
    let p = page(&[
        tagged("finished", "executed", "9f1c4b7e2a6d40518c3b9e0f7a2d5c81"),
        r#"{"order_id":"webui","status":"resting","ticker":"KXTIME-26-ZOH"}"#.to_string(),
    ]);
    let g = gw(vec![(200, &p)]);
    assert!(
        g.resting_order_ids().unwrap().is_empty(),
        "nothing of ours rests, and the untagged row is not ours to claim"
    );
}

/// An empty account is not a broken one. No rows means no evidence either way,
/// and it must arm — this is the ordinary state of a fresh key.
#[test]
fn an_empty_history_is_clean_not_unproven() {
    let g = gw(vec![(200, r#"{"orders":[],"cursor":null}"#)]);
    assert!(g.resting_order_ids().unwrap().is_empty());
    let g = gw(vec![(200, r#"{"orders":[],"cursor":null}"#)]);
    g.cancel_all_open().expect("an empty book cannot be a premise failure");
}

/// The operator escape hatch. This change added a way for the engine to REFUSE
/// TO START, and the documented manual remedy (`scripts/kalshi_cancel_all.py`)
/// is forbidden by the Rust-only scope. `--sweep-unscoped` restores exactly the
/// pre-2026-07-29 behaviour: cancel every resting order, whoever placed it.
#[test]
fn sweep_unscoped_restores_the_account_wide_cancel() {
    let p = r#"{"orders":[
        {"order_id":"r1","status":"resting"},
        {"order_id":"theirs","status":"resting","client_order_id":"9f1c4b7e2a6d40518c3b9e0f7a2d5c81"}
    ],"cursor":null}"#;
    let g = gw(vec![(200, p), (200, "{}"), (200, "{}")]).with_unscoped_sweep(true);
    g.cancel_all_open().expect("the override must not refuse");
    let cancelled: Vec<String> = g.transport.sent()[1..].iter().map(|s| s.path.clone()).collect();
    assert_eq!(
        cancelled,
        vec![
            "/trade-api/v2/portfolio/events/orders/r1",
            "/trade-api/v2/portfolio/events/orders/theirs",
        ],
        "everything resting, including another workstream's — that is the point of the flag"
    );
}

/// The catch an UNSCOPED sweep was the only backstop for, and the thing scoping
/// must not cost: a place that reached the venue and rested while its answer was
/// lost. The engine holds no venue id for it and its own cancel path can never
/// reach it.
///
/// It survives scoping because the tag goes out IN THE CREATE BODY, so the
/// order is already carrying it the first time the list shows it — no ack
/// needed. Same for an order a PREVIOUS run left resting through a SIGKILL:
/// `is_ours` is a property of this codebase's ids, not of one process's seed,
/// so both of the ids below are ours despite neither being minted here.
#[test]
fn a_place_whose_ack_never_came_back_is_still_caught_by_the_sweep() {
    let p = page(&[
        tagged("never-acked", "resting", "m1785257819053"),
        tagged("last-run", "resting", "h1785171419001"),
    ]);
    let g = gw(vec![(200, &p), (200, "{}"), (200, "{}")]);
    g.cancel_all_open().unwrap();
    let cancelled: Vec<String> = g.transport.sent()[1..].iter().map(|s| s.path.clone()).collect();
    assert_eq!(
        cancelled,
        vec![
            "/trade-api/v2/portfolio/events/orders/never-acked",
            "/trade-api/v2/portfolio/events/orders/last-run",
        ],
        "an order this process could not name, and one from a run that is gone"
    );
}

/// A human placing ONE order through Kalshi's own web UI must not be able to
/// stop this process arming.
///
/// That order carries no `client_order_id` at all. An earlier cut of this
/// change counted every untagged resting row against the proof, which would
/// have turned a routine manual order into `startup_sweep` failing and `main`
/// exiting 10. It is not ours to cancel and not ours to prove — the premise
/// check above is what stops that leniency from hiding a non-echoing list,
/// and it is satisfied here by the tagged row alongside.
#[test]
fn a_web_ui_order_with_no_tag_is_left_alone_and_does_not_block_arming() {
    let p = page(&[
        tagged("ours", "resting", "m1785257819045"),
        r#"{"order_id":"webui","status":"resting","ticker":"KXTIME-26-ZOH"}"#.to_string(),
    ]);
    let g = gw(vec![(200, &p), (200, "{}")]);
    g.cancel_all_open().unwrap();
    let sent = g.transport.sent();
    assert_eq!(sent.len(), 2, "one list read, one cancel — not the human's order");
    assert_eq!(sent[1].path, "/trade-api/v2/portfolio/events/orders/ours");

    let g = gw(vec![(200, &p)]);
    assert_eq!(
        g.resting_order_ids().unwrap(),
        vec!["ours"],
        "the untagged row must not sit in the proof forever and wedge the sweep"
    );
}

/// The grammar itself, in the two directions that matter on a shared key.
#[test]
fn ownership_is_decided_by_the_tag_this_stack_mints() {
    use arb_venue::gateway::is_ours;
    for id in [
        "m1785257819045",
        "h1",
        "t42",
        // The venue-truth naked-leg completer's own space. It shares this key
        // with the engine's `h` hedges, so the sweep has to reach it too — an
        // id the sweep does not recognise is an order a halt leaves resting.
        "n1785300830679",
        // The liquidity-incentive quoter rests 200-lots on markets the engine
        // leaves alone; a halt must reach those too.
        "l1794380000000",
        "rehearse-1785197117443",
        "sweep-1234",
        "m0",
    ] {
        assert!(is_ours(id), "{id} is minted by this tree");
    }
    for id in [
        "9f1c4b7e2a6d40518c3b9e0f7a2d5c81", // Python: uuid.uuid4().hex
        "",
        "m",             // a prefix with no counter is not an id
        "m17852578-1",   // nor one with anything but digits behind it
        "manual-order",  // a word that merely starts with `m`
        "naked-1",       // nor one that merely starts with `n`
        "lip-1",         // nor one that merely starts with `l`
        "theirs",
    ] {
        assert!(!is_ours(id), "{id} must never be swept as ours");
    }
    // `t` shadows any longer prefix starting with it. Today no id reaches a
    // second arm, but the loop must keep looking rather than answer on the
    // first prefix that matches — the bug would be a silently NARROWER sweep.
    assert!(!is_ours("take-1"), "a `take-` id must not be answered by the `t` arm");
}

/// The rehearsal contract: place 1 contract at 1c, confirm it RESTS, cancel.
#[test]
fn rehearse_places_one_contract_at_a_penny_confirms_it_rests_then_cancels() {
    let g = gw(vec![(201, ORDER_RESTING), (200, ORDER_RESTING), (200, "{}")]);
    let oid = g.rehearse("KXTEST").unwrap();
    assert_eq!(oid, "o-1");

    let sent = g.transport.sent();
    assert_eq!(sent.len(), 3, "place, status, cancel — nothing else");

    let b = sent[0].body.as_ref().unwrap();
    assert_eq!(b["count"], "1.00", "exactly ONE contract");
    assert_eq!(b["price"], "0.0100", "1c — far below any real bid");
    assert_eq!(b["post_only"], true, "must rest, never cross");
    assert_eq!(b["side"], "bid", "YES axis, bid side");

    assert_eq!(sent[1].method, "GET");
    assert_eq!(sent[1].path, "/trade-api/v2/portfolio/orders/o-1");
    assert_eq!(sent[2].method, "DELETE");
}

/// If the order did not rest, the rehearsal FAILS loudly rather than reporting
/// a pass — an order that vanishes between place and status is the exact
/// failure this exists to catch.
#[test]
fn rehearse_fails_when_the_order_never_rested() {
    let executed = r#"{"order":{"order_id":"o-1","status":"executed"}}"#;
    let g = gw(vec![(201, ORDER_RESTING), (200, executed), (200, "{}")]);
    match g.rehearse("KXTEST") {
        Err(VenueError::Status { endpoint: "kalshi rehearse", body, .. }) => {
            assert!(body.contains("did not rest"), "{body}");
        }
        other => panic!("expected a rehearsal failure, got {other:?}"),
    }
}

/// A missing money field is an error, never a silent 0.
#[test]
fn a_missing_balance_field_is_a_typed_error() {
    let g = gw(vec![(200, r#"{}"#)]);
    assert!(matches!(g.balances(), Err(VenueError::MissingField { .. })));
}

/// The local budget refuses a background READ before the venue has to 429 us.
#[test]
fn an_exhausted_local_rate_budget_refuses_a_read_without_sending() {
    let g = KalshiGateway::with_transport(
        signer(),
        RateLimiter::from_per_minute(0.0, 0),
        MockTransport::new(vec![]),
    );
    assert!(matches!(g.balances(), Err(VenueError::RateLimited { .. })));
    assert!(matches!(g.order_status("o-1"), Err(VenueError::RateLimited { .. })));
    assert!(g.transport.sent().is_empty(), "nothing may reach the wire");
}

/// A hedge / take-take leg: IOC, not post-only. It is sent because a maker leg
/// has ALREADY filled, so it is the one call that must never be refused.
fn hedge_req() -> PlaceRequest {
    PlaceRequest {
        market: "KXTEST".into(),
        side: Side::Ask,
        price: "0.3000".into(),
        qty: 5,
        tif: Tif::Ioc,
        post_only: false,
        client_order_id: "h-1".into(),
    }
}

/// `xv-shared-api-budget`: "the order/hedge path must bypass it and never
/// wait." Before 2026-07-29 it did neither, and this is the hazard that left —
/// a LATENT one, never yet fired: the busiest armed run wrote 417 orders in
/// 5.2h (~1.3/min) against a bucket of 60, and no `exec_failed` on record is a
/// rate-limit refusal (the only four, 2026-07-28 12:51, are Kalshi 409
/// `order_already_exists`). The hazard: a drained bucket answers `RateLimited`
/// before anything is signed or sent, `run_executor` logs FAILED and drops the
/// command, and the maker leg that has ALREADY filled is left naked while the
/// bucket refills at 1/s under a quoter that keeps spending it.
#[test]
fn a_drained_budget_does_not_refuse_the_hedge_or_its_cancel() {
    let g = KalshiGateway::with_transport(
        signer(),
        RateLimiter::from_per_minute(0.0, 0), // not one token, ever
        MockTransport::new(vec![(201, ORDER_RESTING), (200, "{}")]),
    );
    assert_eq!(g.place(&hedge_req()).unwrap().order_id, "o-1");
    g.cancel(&CancelRequest { by: CancelBy::VenueId("o-1".into()), market_slug: None })
        .unwrap();

    let sent = g.transport.sent();
    assert_eq!(sent.len(), 2, "both reached the wire");
    assert_eq!(sent[0].method, "POST");
    assert_eq!(sent[1].method, "DELETE");
}

/// A reprice is a cancel plus a place, and both spend a CRITICAL token — two
/// per quote update, against the 60 the live sinks are built with, refilling
/// at 1/s. Ordinary quoting therefore draws down the budget a hedge would need,
/// and a reprice rate above one every two seconds exhausts it. Neither half
/// spends anything now, and the READ budget they were sharing is untouched.
#[test]
fn repricing_starves_neither_the_hedge_nor_the_read_budget() {
    const REPRICES: usize = 200;
    let mut replies: Vec<(u16, &str)> = Vec::new();
    for _ in 0..REPRICES {
        replies.push((200, "{}")); // cancel the resting quote
        replies.push((201, ORDER_RESTING)); // ...and re-place it
    }
    replies.push((201, ORDER_RESTING)); // the hedge, after all that quoting
    replies.push((200, ORDER_RESTING)); // and a background status poll

    let g = KalshiGateway::with_transport(
        signer(),
        // A read budget of exactly ONE token: 200 reprices must not take it.
        RateLimiter::from_per_minute(1.0, 0),
        MockTransport::new(replies),
    );
    for _ in 0..REPRICES {
        g.cancel(&CancelRequest { by: CancelBy::VenueId("o-1".into()), market_slug: None })
            .unwrap();
        g.place(&place_req()).unwrap(); // post-only GTC: a maker quote
    }

    assert!(g.place(&hedge_req()).is_ok(), "{REPRICES} reprices cost the hedge nothing");
    assert!(g.order_status("o-1").is_ok(), "nor the read budget its only token");
    assert_eq!(g.transport.sent().len(), REPRICES * 2 + 2);
}

/// The kill sweep is an order-path operation that begins with a READ: Kalshi's
/// `cancel_all_open` pages `all_orders()` before it can cancel anything, and
/// `resting_order_ids` — the only evidence `cancel_all_and_verify` accepts —
/// is the same read. Metering those left the halt itself refusable by a token
/// bucket, which is the hazard this whole change exists to remove.
#[test]
fn a_drained_budget_does_not_refuse_the_kill_sweep() {
    // the RECORDED row shape, so this asserts nothing about the tag; the
    // property under test is the budget, and it holds on either sweep path.
    let page = r#"{"orders":[{"order_id":"66e1c799-507b","status":"resting"}],"cursor":null}"#;
    let g = KalshiGateway::with_transport(
        signer(),
        RateLimiter::from_per_minute(0.0, 0), // not one token, ever
        MockTransport::new(vec![(200, page), (200, "{}")]),
    )
    .with_unscoped_sweep(true);
    assert_eq!(g.resting_order_ids().unwrap(), vec!["66e1c799-507b"], "the proof read goes");

    let g = KalshiGateway::with_transport(
        signer(),
        RateLimiter::from_per_minute(0.0, 0),
        MockTransport::new(vec![(200, page), (200, "{}")]),
    )
    .with_unscoped_sweep(true);
    g.cancel_all_open().expect("a halt must not be refusable by a local budget");
    let sent = g.transport.sent();
    assert_eq!(sent.len(), 2, "the list read, then the DELETE");
    assert_eq!(sent[1].method, "DELETE");
}

/// The other order-path call that must read first: a client-id cancel resolves
/// OUR id against the venue's own order list (`find_ours`). The engine emits
/// one on `CancelWork::Escalate` — a place whose ack never arrived — so this is
/// an armed path, and refusing its read refuses the cancel.
#[test]
fn a_drained_budget_does_not_refuse_a_cancel_that_must_read_first() {
    let page = r#"{"orders":[
        {"order_id":"66e1c799-507b","status":"resting","client_order_id":"m1785257819045"}
    ],"cursor":null}"#;
    let g = KalshiGateway::with_transport(
        signer(),
        RateLimiter::from_per_minute(0.0, 0), // not one token, ever
        MockTransport::new(vec![(200, page), (200, "{}")]),
    );
    g.cancel(&CancelRequest {
        by: CancelBy::ClientId("m1785257819045".into()),
        market_slug: None,
    })
    .expect("a resolvable client id must cancel on any budget");

    let sent = g.transport.sent();
    assert_eq!(sent.len(), 2, "one list read, one DELETE");
    assert_eq!(sent[1].path, "/trade-api/v2/portfolio/events/orders/66e1c799-507b");
}

// ------------------------------------------- create-response shapes (live) ---

/// The create path does NOT answer with the single-order GET envelope. The
/// first live smoke (2026-07-27) failed with "missing required field `order`"
/// AFTER the order was already resting. Accept every shape Python tolerates.
#[test]
fn a_create_response_is_read_in_any_of_its_shapes() {
    for (label, body) in [
        ("enveloped", r#"{"order":{"order_id":"o-1","status":"resting"}}"#),
        ("bare", r#"{"order_id":"o-1","status":"resting"}"#),
        ("plural", r#"{"orders":[{"order_id":"o-1","status":"resting"}]}"#),
    ] {
        let g = gw(vec![(201, body)]);
        let o = g.place(&place_req()).unwrap_or_else(|e| panic!("{label}: {e}"));
        assert_eq!(o.order_id, "o-1", "{label}");
    }
}

/// An unreadable create must carry the RAW body, so the shape is in the log
/// rather than guessed at a second time.
#[test]
fn an_unreadable_create_reports_the_raw_body() {
    let g = gw(vec![(201, r#"{"weird":"shape"}"#), (200, r#"{"orders":[],"cursor":null}"#)]);
    match g.place(&place_req()) {
        Err(VenueError::Parse { endpoint: "kalshi:create", detail }) => {
            assert!(detail.contains(r#"{"weird":"shape"}"#), "{detail}");
        }
        other => panic!("expected a Parse error carrying the body, got {other:?}"),
    }
}

// ------------------------------------------------ leave nothing behind ---

/// The rehearsal's whole promise. If the status check fails, the order must
/// STILL be cancelled — the first live run left one resting because the error
/// path returned early.
#[test]
fn a_failed_status_check_still_cancels_the_order() {
    let executed = r#"{"order":{"order_id":"o-1","status":"executed"}}"#;
    let g = gw(vec![(201, ORDER_RESTING), (200, executed), (200, "{}")]);
    assert!(g.rehearse("KXTEST").is_err());
    let sent = g.transport.sent();
    assert_eq!(sent.len(), 3, "place, status, cancel");
    assert_eq!(sent[2].method, "DELETE", "the order MUST be cancelled anyway");
    assert_eq!(sent[2].path, "/trade-api/v2/portfolio/events/orders/o-1");
}

/// Same promise when the status call itself errors out.
#[test]
fn a_status_call_that_errors_still_cancels_the_order() {
    let g = gw(vec![(201, ORDER_RESTING), (500, "boom"), (200, "{}")]);
    assert!(g.rehearse("KXTEST").is_err());
    let sent = g.transport.sent();
    assert_eq!(sent[2].method, "DELETE", "a 500 on status must not orphan the order");
}

/// A cancel that fails is escalated in the loudest terms — this is the only
/// outcome where something really is left on the venue.
#[test]
fn a_cancel_that_fails_says_check_the_venue() {
    let g = gw(vec![(201, ORDER_RESTING), (200, ORDER_RESTING), (500, "nope")]);
    match g.rehearse("KXTEST") {
        Err(VenueError::Status { body, .. }) => {
            assert!(body.contains("COULD NOT BE CANCELLED"), "{body}");
            assert!(body.contains("CHECK THE VENUE"), "{body}");
        }
        other => panic!("expected a loud escalation, got {other:?}"),
    }
}

/// The nastiest case: the POST reached the venue but we could not read the
/// reply, so we never learned the order id. The client_order_id is the only
/// handle on it — sweep, cancel, and report the recovery.
#[test]
fn an_unreadable_create_recovers_the_orphan_by_client_order_id() {
    // create (unreadable) -> all_orders page -> DELETE the match
    let page = r#"{"orders":[
        {"order_id":"other","status":"resting","client_order_id":"someone-else"},
        {"order_id":"orphan","status":"resting","client_order_id":"THE-COID"}
    ],"cursor":null}"#;
    let g = gw(vec![(201, r#"{"unreadable":true}"#), (200, page), (200, "{}")]);

    // rehearse mints its own coid, so drive the recovery path directly.
    match g.place(&place_req()) {
        Err(VenueError::Parse { .. }) => {}
        other => panic!("expected an unreadable create, got {other:?}"),
    }
    let recovered = g.cancel_by_client_order_id("THE-COID").unwrap();
    assert_eq!(recovered.as_deref(), Some("orphan"));
    let sent = g.transport.sent();
    assert_eq!(sent[2].method, "DELETE");
    assert_eq!(
        sent[2].path, "/trade-api/v2/portfolio/events/orders/orphan",
        "only the order carrying OUR client_order_id"
    );
}

/// Nothing of ours resting => nothing to clean up, and nothing cancelled.
#[test]
fn the_orphan_sweep_cancels_nothing_when_no_order_is_ours() {
    let page = r#"{"orders":[{"order_id":"other","status":"resting","client_order_id":"not-ours"}],"cursor":null}"#;
    let g = gw(vec![(200, page)]);
    assert_eq!(g.cancel_by_client_order_id("THE-COID").unwrap(), None);
    assert_eq!(g.transport.sent().len(), 1, "no DELETE may be sent");
}

// ------------------------------------------------- lost-response recovery ---
//
// `cancel_by_client_order_id` above is the REHEARSAL's recovery and has only
// ever run there. `recover_place` is the trait hook `arb-trader`'s executor
// calls on every place whose answer was lost, and Kalshi answered it with the
// trait DEFAULT — `Ok(None)`, i.e. "the venue never saw it" — about an order
// that is carrying our tag on the venue right now.

/// The maker half: a place we could not read the answer for is RESTING at the
/// venue, and the tag that went out in the create body is what finds it. Before
/// this, the executor was told nothing was there and the order rested under an
/// id this process could never address.
#[test]
fn a_place_whose_answer_was_lost_is_recovered_by_its_client_order_id() {
    let p = page(&[
        tagged("someone-elses", "resting", "9f1c4b7e2a6d40518c3b9e0f7a2d5c81"),
        tagged("ours", "resting", "c-1"),
    ]);
    let g = gw(vec![(200, &p)]);
    assert_eq!(
        g.recover_place(&place_req(), &HashSet::new()).unwrap().as_deref(),
        Some("ours"),
        "the venue's own id for the order carrying OUR client_order_id"
    );
}

/// The hedge half, and the one that costs money. An IOC fills in the instant it
/// is accepted, so a lost response can hide an order that has already EXECUTED
/// — `Ours::Gone`, not resting. The id still has to come back: a fill arrives
/// under the venue's id and nothing else, and without the ack that names it the
/// obligation reads zero and the retry buys the hedge a second time.
#[test]
fn a_lost_place_that_already_executed_still_gives_its_id_back() {
    let p = page(&[tagged("ours", "executed", "c-1")]);
    let g = gw(vec![(200, &p)]);
    assert_eq!(
        g.recover_place(&place_req(), &HashSet::new()).unwrap().as_deref(),
        Some("ours"),
        "an executed order is not an order the engine may forget"
    );
}

/// NOT ON THE ACCOUNT IS NOT PROOF THE VENUE NEVER TOOK IT. The order list lags
/// a write, and this is only reached when the answer was LOST, so `Ok(None)` —
/// which the executor handles in silence — would be an affirmative claim of the
/// one thing that cannot be checked. It is an error, and the caller shouts.
///
/// It is also the one answer that needs the COMPLETE account, so the walk must
/// not stop early on the way to it.
#[test]
fn a_lost_place_the_list_does_not_show_is_never_reported_as_never_placed() {
    let p1 = format!(
        r#"{{"orders":[{}],"cursor":"CUR"}}"#,
        tagged("someone-elses", "resting", "9f1c4b7e2a6d40518c3b9e0f7a2d5c81")
    );
    let p2 = page(&[tagged("older", "canceled", "m1")]);
    let g = gw(vec![(200, &p1), (200, &p2)]);
    match g.recover_place(&place_req(), &HashSet::new()) {
        Err(VenueError::Status { endpoint: "kalshi recover_place", body, .. }) => {
            assert!(body.contains("LAGS a write"), "{body}");
        }
        other => panic!("absence cannot be reported as never-placed, got {other:?}"),
    }
    assert_eq!(
        g.transport.sent().len(),
        2,
        "and 'not on the account' is only sound over the whole account"
    );
}

/// THE BUDGET. `/portfolio/orders` is the full HISTORY, 100 rows a page, and
/// every page is a signed request on the order path's own priority (quirk
/// `xv-shared-api-budget`). A recovery that has already FOUND its order learns
/// nothing from the rest of the account, so it must not pay for it — a burst of
/// timeouts must not turn into a burst of full history walks.
#[test]
fn a_recovery_that_has_its_answer_does_not_page_the_rest_of_the_account() {
    let p1 = format!(r#"{{"orders":[{}],"cursor":"CUR"}}"#, tagged("ours", "resting", "c-1"));
    let p2 = page(&[tagged("later", "resting", "m2")]);
    let g = gw(vec![(200, &p1), (200, &p2)]);
    assert_eq!(
        g.recover_place(&place_req(), &HashSet::new()).unwrap().as_deref(),
        Some("ours")
    );
    assert_eq!(g.transport.sent().len(), 1, "page 2 cannot change the answer");
}

/// ...and it fires ONLY on a resting row, so the executed case — the one that
/// costs money — pays the FULL walk. Pinned rather than left implicit: a later
/// page could still hold a resting row for the same tag and that answer has to
/// win, so this cost is deliberate and must not be optimised away by accident.
#[test]
fn an_executed_order_still_costs_the_whole_walk() {
    let p1 = format!(r#"{{"orders":[{}],"cursor":"CUR"}}"#, tagged("ours", "executed", "c-1"));
    let p2 = page(&[tagged("later", "resting", "m2")]);
    let g = gw(vec![(200, &p1), (200, &p2)]);
    assert_eq!(
        g.recover_place(&place_req(), &HashSet::new()).unwrap().as_deref(),
        Some("ours")
    );
    assert_eq!(
        g.transport.sent().len(),
        2,
        "a resting row for the same tag on a later page would have to beat it"
    );
}

/// THE PREMISE, on the arm that had no check. `resting_order_ids` and
/// `cancel_all_open` both refuse over a list that echoes no `client_order_id` at
/// all; the recovery read the same list and did not, so on a non-echoing list it
/// would report the LAG — "the order list has not caught up" — about a lookup
/// that is structurally blind and will answer the same way for ever.
#[test]
fn a_recovery_over_a_list_that_echoes_no_tags_says_so_instead_of_blaming_the_lag() {
    let p = r#"{"orders":[
        {"order_id":"a","status":"resting","ticker":"KXTEST"},
        {"order_id":"b","status":"executed","ticker":"KXTEST"}
    ],"cursor":null}"#;
    let g = gw(vec![(200, p)]);
    match g.recover_place(&place_req(), &HashSet::new()) {
        Err(VenueError::Status { endpoint: "kalshi orders", body, .. }) => {
            assert!(body.contains("not one of 2 order(s)"), "{body}");
            assert!(body.contains("--sweep-unscoped"), "names the way out: {body}");
            assert!(
                !body.contains("LAGS a write"),
                "a blind lookup must not be reported as a lagging one: {body}"
            );
        }
        other => panic!("expected the premise refusal, got {other:?}"),
    }
}

/// The cursor walk is BOUNDED. It is the one read with no deadline, its longest
/// run is the recovery's own not-found path, and it holds the executor's serial
/// blocking hop while it runs.
#[test]
fn a_cursor_that_never_terminates_is_an_error_not_an_endless_walk() {
    let forever = format!(r#"{{"orders":[{}],"cursor":"CUR"}}"#, tagged("o", "resting", "m1"));
    let g = gw(vec![(200, &forever); 210]);
    match g.all_orders() {
        Err(VenueError::Status { endpoint: "kalshi orders", body, .. }) => {
            assert!(body.contains("still has a cursor after 200 pages"), "{body}");
        }
        other => panic!("an unbounded walk is not an answer, got {other:?}"),
    }
    assert_eq!(g.transport.sent().len(), 200, "it stops AT the cap, not past it");
}

/// ...and the early stop is scoped to the caller that has its answer. The sweep
/// asks a different question — is this account CLEAN — which the newest page
/// cannot answer, so it reads every resting order behind that page too.
#[test]
fn the_sweep_reads_the_resting_orders_behind_the_newest_page() {
    let p1 = format!(r#"{{"orders":[{}],"cursor":"CUR"}}"#, tagged("ours", "resting", "m1"));
    let p2 = page(&[tagged("ours", "resting", "m1"), tagged("later", "resting", "m2")]);
    let g = gw(vec![(200, &p1), (200, &p2)]);
    let mut ids = g.resting_order_ids().unwrap();
    ids.sort();
    assert_eq!(ids, vec!["later".to_string(), "ours".to_string()]);
}

/// The EXACT create body Kalshi returned on 2026-07-27. No `status`, no
/// `ticker`, and `fill_count` rather than `fill_count_fp`. Pinned verbatim so
/// the shape that broke two live smokes can never break a third.
#[test]
fn the_real_kalshi_create_response_parses() {
    const LIVE: &str = r#"{"client_order_id":"rehearse-1785197117443","fill_count":"0.00","order_id":"e68b62c0-b2f7-4c2c-b7f0-9d0d86965cfc","remaining_count":"1.00","ts_ms":1785197117488}"#;
    let g = gw(vec![(201, LIVE)]);
    let o = g.place(&place_req()).expect("the live create shape must parse");
    assert_eq!(o.order_id, "e68b62c0-b2f7-4c2c-b7f0-9d0d86965cfc");
    assert_eq!(o.client_order_id.as_deref(), Some("rehearse-1785197117443"));
    assert_eq!(o.filled_qty(), 0, "fill_count is read like fill_count_fp");
    assert!(o.status.is_none(), "a create carries NO status");
    assert!(!o.is_resting(), "'exists' must never be mistaken for 'resting'");
}

/// Following the create with the GET is therefore mandatory, not belt-and-
/// braces: the create alone cannot tell us the order rested.
#[test]
fn rehearse_passes_on_the_real_create_shape_via_the_status_get() {
    const LIVE: &str = r#"{"client_order_id":"c","fill_count":"0.00","order_id":"o-1","remaining_count":"1.00","ts_ms":1}"#;
    let g = gw(vec![(201, LIVE), (200, ORDER_RESTING), (200, "{}")]);
    assert_eq!(g.rehearse("KXTEST").unwrap(), "o-1");
    let sent = g.transport.sent();
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[1].path, "/trade-api/v2/portfolio/orders/o-1", "status comes from the GET");
    assert_eq!(sent[2].method, "DELETE");
}

/// Kalshi is not read-your-writes: a GET on a just-placed order 404s for a
/// beat. That 404 means "not yet", not "no such order" — the create already
/// proved it exists. The third live smoke (2026-07-27) failed exactly here.
#[test]
fn a_404_on_a_freshly_created_order_is_retried_not_believed() {
    let g = KalshiGateway::with_transport(
        signer(),
        RateLimiter::from_per_minute(600.0, 0),
        MockTransport::new(vec![
            (201, ORDER_RESTING),
            (404, r#"{"error":{"code":"not_found"}}"#), // query service lagging
            (404, r#"{"error":{"code":"not_found"}}"#),
            (200, ORDER_RESTING),                        // ...now visible
            (200, "{}"),                                 // cancel
        ]),
    )
    .with_settle(std::time::Duration::ZERO, 8);

    assert_eq!(g.rehearse("KXTEST").unwrap(), "o-1", "the lag must not fail the run");
    let sent = g.transport.sent();
    assert_eq!(sent.len(), 5, "place, 3 status polls, cancel");
    assert_eq!(sent[4].method, "DELETE");
}

/// But a 404 that never clears still fails — and still cancels.
#[test]
fn an_order_that_never_becomes_visible_fails_and_is_still_cancelled() {
    let g = KalshiGateway::with_transport(
        signer(),
        RateLimiter::from_per_minute(600.0, 0),
        MockTransport::new(vec![
            (201, ORDER_RESTING),
            (404, "{}"),
            (404, "{}"),
            (200, "{}"), // cancel still fires
        ]),
    )
    .with_settle(std::time::Duration::ZERO, 2);

    assert!(g.rehearse("KXTEST").is_err());
    let sent = g.transport.sent();
    assert_eq!(sent.len(), 4);
    assert_eq!(sent[3].method, "DELETE", "never leave it resting");
}

// ------------------------------------------------------- fill history (K6) ---

/// The `GET /portfolio/fills` row SHAPE, field for field, as the live dump
/// carries it — and, deliberately, none of its content: this repo is public, so
/// the ids, ticker, prices and fees are synthetic. What is reproduced from the
/// venue is the field SET (every key the dump has, including the ones this
/// parser ignores) and the one property the reconciliation depends on: a single
/// order filled in two FRACTIONAL pieces that sum to its whole size. `ts` is
/// synthetic too, and consistent with `created_time`: on every row of the live
/// dump the two agree exactly, and a fixture whose whole value is being
/// EVIDENCE must not contradict the rows it stands in for.
const LIVE_FILLS: &str = r#"{"fills":[
 {"action":"sell","book_side":"ask","count_fp":"2.13","created_time":"2026-01-01T00:00:00.000000Z",
  "fee_cost":"0.010000","fill_id":"fill-a","is_taker":true,
  "market_ticker":"KXSHAPE-TEST","no_price_dollars":"0.5000",
  "order_id":"order-1","outcome_side":"no","side":"no",
  "subaccount_number":0,"ticker":"KXSHAPE-TEST",
  "trade_id":"fill-a","ts":1767225600,"yes_price_dollars":"0.5000"},
 {"action":"sell","book_side":"ask","count_fp":"1.87","created_time":"2026-01-01T00:00:00.000000Z",
  "fee_cost":"0.010000","fill_id":"fill-b","is_taker":true,
  "market_ticker":"KXSHAPE-TEST","no_price_dollars":"0.5000",
  "order_id":"order-1","outcome_side":"no","side":"no",
  "subaccount_number":0,"ticker":"KXSHAPE-TEST",
  "trade_id":"fill-b","ts":1767225600,"yes_price_dollars":"0.5000"}
]}"#;

/// K6: the row shape parses, and the two fields the reconciliation is FOR —
/// `trade_id` and `order_id` — survive it. A count alone would only let a
/// caller overwrite a running total; the id is what lets it MERGE.
///
/// `fill_id` and `trade_id` are equal on every row of the live dump. They are
/// still read as separate fields, because the WS `fill` frame carries only
/// `trade_id` and that is the one that has to match.
#[test]
fn the_kalshi_fills_row_shape_parses_with_its_trade_ids() {
    let g = gw(vec![(200, LIVE_FILLS)]);
    let rows = g.fills_since(0).expect("the fills row shape must parse");
    assert_eq!(rows.len(), 2);
    // Both rows share a timestamp, so assert membership rather than order.
    let ids: Vec<&str> = rows.iter().map(|r| r.trade_id.as_str()).collect();
    assert!(ids.contains(&"fill-a"), "{ids:?}");
    assert!(ids.contains(&"fill-b"), "{ids:?}");
    for r in &rows {
        assert_eq!(r.order_id, "order-1", "two fills, ONE order — that is the whole point");
        assert_eq!(r.market(), "KXSHAPE-TEST");
    }
    let sent = g.transport.sent();
    assert_eq!(sent[0].method, "GET");
    assert_eq!(sent[0].path, "/trade-api/v2/portfolio/fills");
    assert_eq!(sent[0].query.as_deref(), Some("limit=100"), "paginated, like /portfolio/orders");
}

/// The dump this fixture came from is a BARE ARRAY — the envelope was stripped
/// by whatever fetched it — while `docs/venue-quirks.md` describes a cursor
/// page. Neither shape may be the one that silently reconciles zero fills.
#[test]
fn a_bare_array_of_fills_parses_like_the_enveloped_one() {
    let bare = LIVE_FILLS.replacen(r#"{"fills":"#, "", 1);
    let bare = bare.strip_suffix('}').expect("trailing brace");
    let g = gw(vec![(200, bare)]);
    assert_eq!(g.fills_since(0).expect("a bare array is a page too").len(), 2);
}

/// An envelope we guessed wrong must FAIL with the body in the error, never
/// return an empty page — an empty page reads as "nothing to reconcile", which
/// is the answer that leaves contracts unhedged.
#[test]
fn an_unrecognised_fills_envelope_is_an_error_carrying_the_body() {
    let g = gw(vec![(200, r#"{"data":{"rows":[]}}"#)]);
    match g.fills_since(0) {
        Err(VenueError::Parse { endpoint, detail }) => {
            assert_eq!(endpoint, "kalshi:fills");
            assert!(detail.contains(r#"{"data":{"rows":[]}}"#), "raw body in the error: {detail}");
        }
        other => panic!("an unreadable page must not read as no fills: {other:?}"),
    }
}

/// Rows come back NEWEST-first in the live dump, so the walk stops at the first
/// row older than the window instead of paging the account's whole history. Without this, every reconnect costs a full history read that
/// grows forever.
#[test]
fn paging_stops_at_the_first_row_older_than_the_window() {
    let page1 = r#"{"fills":[
      {"trade_id":"t3","order_id":"o1","count_fp":"1.00","ticker":"KX","ts":300},
      {"trade_id":"t2","order_id":"o1","count_fp":"1.00","ticker":"KX","ts":200},
      {"trade_id":"t1","order_id":"o1","count_fp":"1.00","ticker":"KX","ts":100}
    ],"cursor":"more"}"#;
    let g = gw(vec![(200, page1), (200, r#"{"fills":[]}"#)]);
    let rows = g.fills_since(200).expect("page");
    assert_eq!(rows.len(), 2, "t1 is before the window");
    assert_eq!(
        rows.iter().map(|r| r.trade_id.as_str()).collect::<Vec<_>>(),
        vec!["t2", "t3"],
        "returned OLDEST first, whatever order the venue used"
    );
    assert_eq!(g.transport.sent().len(), 1, "the cursor is not followed past the window");
}

/// ...but ONLY on a page it can see is descending. Nothing in this repo
/// produces the dump the newest-first claim comes from, so an oldest-first
/// venue is not ruled out — and against one, an unconditional early stop
/// discards page 1 as entirely pre-window and answers `Ok(vec![])`. That is a
/// permanently inert reconciliation reporting itself healthy: `recovered` 0,
/// `failures` 0, every gauge green, contracts unhedged.
#[test]
fn an_ascending_page_is_not_early_stopped() {
    let page1 = r#"{"fills":[
      {"trade_id":"t1","order_id":"o1","count_fp":"1.00","ts":100},
      {"trade_id":"t2","order_id":"o1","count_fp":"1.00","ts":150}
    ],"cursor":"more"}"#;
    let page2 = r#"{"fills":[
      {"trade_id":"t3","order_id":"o1","count_fp":"1.00","ts":300},
      {"trade_id":"t4","order_id":"o1","count_fp":"1.00","ts":400}
    ]}"#;
    let g = gw(vec![(200, page1), (200, page2)]);
    let rows = g.fills_since(200).expect("page");
    assert_eq!(g.transport.sent().len(), 2, "page 1 is ALL pre-window; it proves nothing");
    assert_eq!(
        rows.iter().map(|r| r.trade_id.as_str()).collect::<Vec<_>>(),
        vec!["t3", "t4"],
        "the in-window rows are on the LAST page when the venue sorts ascending"
    );
}

/// A page whose rows all share a timestamp proves nothing either: it is
/// simultaneously non-increasing and non-decreasing, so it is evidence of
/// neither direction. Equal-`ts` runs are ordinary here — a fill split across
/// price levels reports its pieces on the same second, which is exactly what
/// the row-shape fixture above is.
#[test]
fn a_constant_timestamp_page_does_not_prove_the_order() {
    let page1 = r#"{"fills":[
      {"trade_id":"t1","order_id":"o1","count_fp":"1.00","ts":100},
      {"trade_id":"t2","order_id":"o1","count_fp":"1.00","ts":100}
    ],"cursor":"more"}"#;
    let page2 = r#"{"fills":[{"trade_id":"t3","order_id":"o1","count_fp":"1.00","ts":300}]}"#;
    let g = gw(vec![(200, page1), (200, page2)]);
    let rows = g.fills_since(200).expect("page");
    assert_eq!(g.transport.sent().len(), 2, "a flat page is not a descending page");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].trade_id, "t3");
}

/// A single-row page proves nothing about sort order either, so it must not
/// end the walk on its own.
#[test]
fn a_one_row_page_does_not_prove_the_order() {
    let page1 = r#"{"fills":[{"trade_id":"t1","order_id":"o1","count_fp":"1.00","ts":100}],
                    "cursor":"more"}"#;
    let page2 = r#"{"fills":[{"trade_id":"t2","order_id":"o1","count_fp":"1.00","ts":300}]}"#;
    let g = gw(vec![(200, page1), (200, page2)]);
    let rows = g.fills_since(200).expect("page");
    assert_eq!(g.transport.sent().len(), 2);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].trade_id, "t2");
}

/// A history longer than the page cap is an ERROR, never a partial list. The
/// caller cannot tell a truncated answer from a complete one, and it uses this
/// to decide whether contracts are unhedged.
#[test]
fn running_out_of_pages_with_a_live_cursor_is_an_error() {
    let page = r#"{"fills":[{"trade_id":"t","order_id":"o1","count_fp":"1.00","ts":300},
                            {"trade_id":"u","order_id":"o1","count_fp":"1.00","ts":301}],
                   "cursor":"never-ends"}"#;
    let g = gw(vec![(200, page); 6]);
    match g.fills_since(0) {
        Err(VenueError::Status { endpoint: "kalshi fills", body, .. }) => {
            assert!(body.contains("truncated"), "say what it refused and why: {body}");
        }
        other => panic!("a truncated history must not read as the whole history: {other:?}"),
    }
    assert_eq!(g.transport.sent().len(), 5, "and it stops at the cap rather than paging forever");
}

/// ...and while every row is inside the window the cursor IS followed.
#[test]
fn paging_follows_the_cursor_while_rows_are_inside_the_window() {
    let page1 = r#"{"fills":[{"trade_id":"t2","order_id":"o1","count_fp":"1.00","ts":200}],
                    "cursor":"c1"}"#;
    let page2 = r#"{"fills":[{"trade_id":"t1","order_id":"o1","count_fp":"1.00","ts":150}]}"#;
    let g = gw(vec![(200, page1), (200, page2)]);
    assert_eq!(g.fills_since(100).expect("pages").len(), 2);
    let sent = g.transport.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1].query.as_deref(), Some("limit=100&cursor=c1"));
}

/// A reconciliation READ is Background — unlike `all_orders`, which is Critical
/// because the cancel path cannot complete without it. Nothing waits on this
/// one, so a spent budget must refuse it rather than earn a venue-side 429
/// (`xv-shared-api-budget`). Proven by draining the bucket, since priority is
/// not otherwise observable from outside.
#[test]
fn the_fill_history_read_spends_the_background_budget() {
    let g = KalshiGateway::with_transport(
        signer(),
        RateLimiter::from_per_minute(0.0, 0), // no background tokens, ever
        MockTransport::new(vec![(200, LIVE_FILLS)]),
    );
    assert!(
        matches!(g.fills_since(0), Err(VenueError::RateLimited { .. })),
        "a spent background budget must refuse the read"
    );
    assert!(g.transport.sent().is_empty(), "and refuse it BEFORE the wire");
}

// ---------------------------------------- net_positions (naked-leg recon) ---

/// The normalized read: ticker -> SIGNED contract count, `position_fp` parsed
/// as the number it is.
#[test]
fn net_positions_are_signed_counts_keyed_by_ticker() {
    let g = gw(vec![(
        200,
        r#"{"market_positions":[{"ticker":"KXA","position_fp":"25.00"},
                                {"ticker":"KXB","position_fp":"-3.5"}]}"#,
    )]);
    let p = g.net_positions().expect("read");
    assert_eq!(p["KXA"], 25.0);
    assert_eq!(p["KXB"], -3.5, "shorts keep their sign");
    assert_eq!(g.transport.sent()[0].query, None, "no query on the first page");
}

/// An ABSENT `position_fp` is 0 — the field is optional in the wire shape and
/// that is what `hedge_naked_legs.py:57` does (`float(p.get("position_fp") or 0)`).
#[test]
fn an_absent_position_count_is_zero() {
    let g = gw(vec![(200, r#"{"market_positions":[{"ticker":"KXA"}]}"#)]);
    assert_eq!(g.net_positions().expect("read")["KXA"], 0.0);
}

/// ...but a PRESENT one that will not parse is an ERROR, never 0. A count
/// folded to zero on our side of a basket makes the other side look naked,
/// and that is the reading a hedger acts on by buying contracts.
#[test]
fn an_unreadable_position_count_is_not_zero() {
    let g = gw(vec![(200, r#"{"market_positions":[{"ticker":"KXA","position_fp":"lots"}]}"#)]);
    match g.net_positions() {
        Err(VenueError::Parse { detail, .. }) => assert!(detail.contains("KXA"), "{detail}"),
        other => panic!("a count we cannot read must not become 0: {other:?}"),
    }
}

/// The cursor is FOLLOWED, unlike `positions()`, which reads one page and
/// ignores it. A ticker on a page nobody read comes back as no entry at all,
/// and a caller reads no entry as zero.
#[test]
fn net_positions_walks_the_cursor() {
    let g = gw(vec![
        (200, r#"{"market_positions":[{"ticker":"KXA","position_fp":"1"}],"cursor":"c1"}"#),
        (200, r#"{"market_positions":[{"ticker":"KXB","position_fp":"2"}],"cursor":""}"#),
    ]);
    let p = g.net_positions().expect("both pages");
    assert_eq!(p.len(), 2, "the second page is not optional: {p:?}");
    assert_eq!(g.transport.sent()[1].query.as_deref(), Some("cursor=c1"));
}

/// A cursor that never terminates is an error, not a short map.
#[test]
fn a_position_cursor_that_never_ends_is_refused() {
    let page = r#"{"market_positions":[{"ticker":"KXA","position_fp":"1"}],"cursor":"c"}"#;
    let g = gw(vec![(200, page); 20]);
    match g.net_positions() {
        Err(VenueError::Status { body, .. }) => assert!(body.contains("truncated"), "{body}"),
        other => panic!("a truncated position map must be refused: {other:?}"),
    }
}

/// A venue that will not answer is not a flat account.
#[test]
fn a_failed_positions_read_is_an_error_not_an_empty_map() {
    let g = gw(vec![(503, "service unavailable")]);
    assert!(g.net_positions().is_err(), "503 must never read as 'nothing held'");
}

// ------------------------------------------------------- the public quote ---
//
// The bodies below are VERBATIM rows from `data/catalogs/kalshi-*.json` — this
// repo's own captures of `GET /markets`, 35,640 of them — trimmed only of the
// fields a quote does not read. Same rule as `error.rs`'s `retry_tests`: a test
// that invents its own input can only prove the parser matches the test.

/// `KXTIMEDECADE20S-30-VZEL`, one of the 7,224 TAPERED markets in the capture.
const MARKET_TAPERED: &str = r#"{"markets":[{"can_close_early":true,
 "event_ticker":"KXTIMEDECADE20S-30","last_price_dollars":"0.3800",
 "liquidity_dollars":"0.0000","market_type":"binary","no_ask_dollars":"0.6200",
 "no_bid_dollars":"0.5800","notional_value_dollars":"1.0000",
 "open_interest_fp":"10348.77","previous_yes_ask_dollars":"0.4300",
 "previous_yes_bid_dollars":"0.3800","price_level_structure":"tapered_deci_cent",
 "price_ranges":[{"end":"0.1000","start":"0.0000","step":"0.0010"},
                 {"end":"0.9000","start":"0.1000","step":"0.0100"},
                 {"end":"1.0000","start":"0.9000","step":"0.0010"}],
 "status":"active","ticker":"KXTIMEDECADE20S-30-VZEL","yes_ask_dollars":"0.4200",
 "yes_bid_dollars":"0.3800"}]}"#;

/// `KXMVESPORTSMULTIGAMEEXTENDED-...-7D6B1E6A6DC`: an ACTIVE market with nothing
/// resting on either side. 1,742 of the captured rows look like this.
const MARKET_EMPTY_BOOK: &str = r#"{"markets":[{
 "price_ranges":[{"end":"1.0000","start":"0.0000","step":"0.0010"}],
 "status":"active","ticker":"KXMVESPORTSMULTIGAMEEXTENDED-S2026FBF4F26EB2B-7D6B1E6A6DC",
 "yes_ask_dollars":"0.0000","yes_bid_dollars":"0.0000"}]}"#;

/// The whole ladder survives the read, in the venue's own order — because the
/// tick is a function of the PRICE on a tapered market and this is the only
/// thing that can say so. `scripts/hedge_naked_legs.py:95-99` keeps the first
/// rung's step and uses it everywhere, which prices a $0.42 order to the tenth
/// of a cent on exactly this market.
#[test]
fn a_market_quote_carries_the_whole_tick_ladder_not_just_the_first_rung() {
    let g = gw(vec![(200, MARKET_TAPERED)]);
    let q = g.market_quote("KXTIMEDECADE20S-30-VZEL").expect("a quote");
    assert_eq!(q.status, "active");
    assert_eq!(q.yes_bid.as_deref(), Some("0.3800"));
    assert_eq!(q.yes_ask.as_deref(), Some("0.4200"));
    assert_eq!(
        q.ladder,
        vec![
            ("0.0000".to_string(), "0.1000".to_string(), "0.0010".to_string()),
            ("0.1000".to_string(), "0.9000".to_string(), "0.0100".to_string()),
            ("0.9000".to_string(), "1.0000".to_string(), "0.0010".to_string()),
        ]
    );
    let sent = &g.transport.sent()[0];
    assert_eq!(sent.method, "GET");
    assert_eq!(sent.path, "/trade-api/v2/markets");
    assert_eq!(sent.query.as_deref(), Some("tickers=KXTIMEDECADE20S-30-VZEL"));
}

/// A hundred markets cost the venue's budget what one does, so the tick ladders
/// are asked for together: one request, a quote for each market asked about,
/// and a row for a market nobody asked about is not handed back as an answer.
#[test]
fn market_quotes_reads_many_markets_in_one_request() {
    let body = r#"{"markets":[
     {"price_ranges":[{"end":"1.0000","start":"0.0000","step":"0.0100"}],
      "status":"active","ticker":"KXA","yes_ask_dollars":"0.4200","yes_bid_dollars":"0.3800"},
     {"price_ranges":[{"end":"1.0000","start":"0.0000","step":"0.0010"}],
      "status":"active","ticker":"KXSTRANGER","yes_ask_dollars":"0.0000","yes_bid_dollars":"0.0000"}]}"#;
    let g = gw(vec![(200, body)]);
    let quotes = g.market_quotes(&["KXA".to_string(), "KXB".to_string()]).expect("quotes");

    let sent = g.transport.sent();
    assert_eq!(sent.len(), 1, "one request for both");
    assert_eq!(sent[0].path, "/trade-api/v2/markets");
    assert_eq!(sent[0].query.as_deref(), Some("limit=2&tickers=KXA,KXB"));
    assert_eq!(quotes.len(), 1, "KXB went unanswered and KXSTRANGER was never asked about");
    assert_eq!(quotes[0].market, "KXA");
    assert_eq!(
        quotes[0].ladder,
        vec![("0.0000".to_string(), "1.0000".to_string(), "0.0100".to_string())]
    );
}

/// A refused read is an error for every market in it, not an empty answer.
#[test]
fn a_refused_market_quotes_read_is_an_error() {
    let g = gw(vec![(429, r#"{"error":{"code":"too_many_requests"}}"#)]);
    assert!(g.market_quotes(&["KXA".to_string()]).is_err());
}

/// THE `0.0000` TRAP. An empty side comes back as `None`, never as a price of
/// zero — `Decimal("0.0000") <= limit` is true for every limit a hedger ever
/// computes, so the Python's reading turns "nothing is offered" into "the
/// cheapest possible offer".
#[test]
fn an_empty_book_side_is_absent_not_a_price_of_zero() {
    let g = gw(vec![(200, MARKET_EMPTY_BOOK)]);
    let q = g
        .market_quote("KXMVESPORTSMULTIGAMEEXTENDED-S2026FBF4F26EB2B-7D6B1E6A6DC")
        .expect("a quote");
    assert_eq!(q.yes_ask, None, "an active market with nothing resting on it");
    assert_eq!(q.yes_bid, None);
}

/// `tickers=` is a FILTER, and a venue that ignored it would hand back somebody
/// else's book. Pricing one market's hedge off another's is not a degraded
/// answer, it is a wrong one.
#[test]
fn a_listing_that_does_not_contain_the_ticker_asked_for_is_an_error() {
    let g = gw(vec![(200, MARKET_TAPERED)]);
    match g.market_quote("KXRATECUT-26DEC31") {
        Err(VenueError::Parse { detail, .. }) => {
            assert!(detail.contains("KXRATECUT-26DEC31"), "{detail}")
        }
        other => panic!("a listing about another market is not this market's quote: {other:?}"),
    }
    // ...and an EMPTY listing is the same refusal, not a quote with no prices.
    let g = gw(vec![(200, r#"{"markets":[]}"#)]);
    assert!(g.market_quote("KXRATECUT-26DEC31").is_err());
}

/// A refusal is a refusal. It must not come back as a market with no book,
/// which is the shape a caller would read as "nothing to trade against".
#[test]
fn a_failed_quote_read_is_an_error_not_an_empty_book() {
    let g = gw(vec![(503, "service unavailable")]);
    assert!(g.market_quote("KXRATECUT-26DEC31").is_err());
}

/// `price_ranges` is REQUIRED. Defaulting it to a penny tick would be a claim
/// about a ladder nobody read, and on the 7,224 tapered markets that claim is
/// false below $0.10 and above $0.90.
#[test]
fn a_market_row_with_no_tick_ladder_is_refused() {
    let g = gw(vec![(
        200,
        r#"{"markets":[{"ticker":"KXA","status":"active","yes_bid_dollars":"0.10",
            "yes_ask_dollars":"0.11"}]}"#,
    )]);
    match g.market_quote("KXA") {
        Err(VenueError::MissingField { field, .. }) => assert_eq!(field, "price_ranges"),
        other => panic!("a ladder we never read must not be defaulted: {other:?}"),
    }
}

// ------------------------------------------------- spendable_cash (C13) ---

/// `balance_dollars`, handed over UNMODIFIED. Kalshi's figure is ALREADY net of
/// the $1.00 per short contract it withholds (quirk
/// `kalshi-short-collateral-one-dollar-per-contract`), so a symmetry argument
/// with PM-US's `buyingPower` that subtracts shorts here double-deducts them.
/// The mock panics on an unexpected request, so this also pins that nothing
/// else — the position list above all — is consulted to derive it.
#[test]
fn kalshi_spendable_cash_is_the_balance_field_untouched() {
    let g = gw(vec![(200, r#"{"balance_dollars":"320.4300"}"#)]);
    assert_eq!(g.spendable_cash().expect("read"), "320.4300");
    assert_eq!(g.transport.sent().len(), 1, "one read, and it is the balance endpoint");
}

/// A venue that did not answer is not an account with no money in it: a cash
/// gate reading "$0" refuses every order, so folding a 503 into one would be a
/// self-inflicted trading halt wearing the costume of a real balance.
#[test]
fn a_kalshi_read_that_failed_is_not_zero_spendable_cash() {
    let g = gw(vec![(503, "service unavailable")]);
    assert!(g.spendable_cash().is_err());
}

#[test]
fn terminal_fill_read_requires_both_terminal_state_and_readable_quantity() {
    for (state, expected) in [("resting", None), ("canceled", Some(2)), ("executed", Some(2)), ("unknown", None)] {
        let body = serde_json::json!({"order":{"order_id":"o-1", "status":state,"fill_count_fp":"2.00"}}).to_string();
        assert_eq!(gw(vec![(200, &body)]).terminal_filled_qty("o-1").unwrap(), expected);
    }
    let missing = r#"{"order":{"order_id":"o-1","status":"canceled"}}"#;
    assert!(gw(vec![(200, missing)]).terminal_filled_qty("o-1").is_err());
}

#[test]
fn terminal_fill_read_waits_for_a_new_order_to_become_visible() {
    let body = r#"{"order":{"order_id":"o-1","status":"executed","fill_count_fp":"7.00"}}"#;
    let g = gw(vec![(404, "not visible yet"), (200, body)])
        .with_settle(std::time::Duration::ZERO, 2);
    assert_eq!(g.terminal_filled_qty("o-1").unwrap(), Some(7));
}

#[test]
fn capital_includes_all_position_pages_without_inventing_values() {
    let g=gw(vec![
        (200,r#"{"balance_dollars":"157.8480","portfolio_value":18949}"#),
        (200,r#"{"market_positions":[{"ticker":"KXA","position_fp":"2.25"}],"cursor":"c1"}"#),
        (200,r#"{"market_positions":[{"ticker":"KXB","position_fp":"-3.5"},{"ticker":"FLAT","position_fp":"0"}],"cursor":""}"#),
    ]);
    let a=g.account_capital().unwrap();
    assert_eq!(a.equity_usd,"347.338000");
    assert_eq!(g.transport.sent().len(),3);
    assert_eq!(a.holdings.len(),2);
    assert_eq!(a.holdings[0].quantity,"2.25");
    assert_eq!(a.holdings[1].quantity,"-3.5");
    assert!(a.holdings.iter().all(|h| h.value_usd.is_none()));
}

#[test]
fn capital_rejects_incomplete_position_reads() {
    let g=gw(vec![(200,r#"{"balance_dollars":"10","portfolio_value":200}"#), (503,"outage")]);
    assert!(g.account_capital().is_err());
}
