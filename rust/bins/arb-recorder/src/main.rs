//! arb-recorder — Rust flight recorder (P1 of the strangler plan).
//!
//! Behavioral transliteration of `python -m arbbot.record.main`: same tape
//! files, same socket line-JSON protocol, same welcome/heal/eviction
//! semantics. Credential posture preserved structurally: this binary
//! contains NO order-placement code path — the only signing is the read-only
//! Kalshi recorder key and the PM-US market-data WS handshake.
//!
//!   arb-recorder --config config/recorder.yaml \
//!       [--data-dir data/raw-rs] [--socket data/arbbot-rs.sock] \
//!       [--health data/health-rs.jsonl] [--shadow]
//!   arb-recorder --parse-check <tape.jsonl>     # byte-identity gate, then exit

mod config;
mod core;
mod health;
mod kalshi;
mod pmintl;
mod pmus;
mod sign;

use crate::core::Core;
use anyhow::{Context, Result};
use arb_core::model::{TapeEvent, Venue};
use arb_tape::broadcast::{Broadcaster, MAX_BUFFER};
use arb_tape::writer::JsonlWriter;
use std::io::BufRead;
use std::sync::Arc;

struct Args {
    config: String,
    data_dir: Option<String>,
    socket: Option<String>,
    health: Option<String>,
    shadow: bool,
    parse_check: Option<String>,
    /// Shadow-safety: force REST polling per venue (never open a WS session
    /// that could contend with the live Python recorder's key sessions).
    /// --poll-only sets both; --kalshi-poll-only / --pmus-poll-only are the
    /// per-venue versions (PM-US has no read-only key, so its WS stays
    /// poll-only in shadows even when Kalshi runs its own rs key).
    kalshi_poll_only: bool,
    pmus_poll_only: bool,
    pmus_poll_interval_s: f64,
    kalshi_poll_interval_s: Option<f64>,
    /// Credential-name infix for the Kalshi recorder key, e.g. "rs" loads
    /// kalshi_recorder_rs_api_key_id / kalshi_recorder_rs_private_key.pem —
    /// the shadow's OWN read-only key, so it never shares a WS session with
    /// the live Python recorder's key.
    kalshi_cred_suffix: Option<String>,
    pmus_cred_suffix: Option<String>,
}

fn parse_args() -> Args {
    let mut a = Args {
        config: "config/recorder.yaml".into(),
        data_dir: None,
        socket: None,
        health: None,
        shadow: false,
        parse_check: None,
        kalshi_poll_only: false,
        pmus_poll_only: false,
        pmus_poll_interval_s: 4.0,
        kalshi_poll_interval_s: None,
        kalshi_cred_suffix: None,
        pmus_cred_suffix: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--config" => a.config = it.next().expect("--config value"),
            "--data-dir" => a.data_dir = it.next(),
            "--socket" => a.socket = it.next(),
            "--health" => a.health = it.next(),
            "--shadow" => a.shadow = true,
            "--poll-only" => {
                a.kalshi_poll_only = true;
                a.pmus_poll_only = true;
            }
            "--kalshi-poll-only" => a.kalshi_poll_only = true,
            "--pmus-poll-only" => a.pmus_poll_only = true,
            "--pmus-poll-interval" => {
                a.pmus_poll_interval_s =
                    it.next().expect("--pmus-poll-interval value").parse().expect("float")
            }
            "--kalshi-poll-interval" => {
                a.kalshi_poll_interval_s =
                    Some(it.next().expect("--kalshi-poll-interval value").parse().expect("float"))
            }
            "--kalshi-cred-suffix" => a.kalshi_cred_suffix = it.next(),
            "--pmus-cred-suffix" => a.pmus_cred_suffix = it.next(),
            "--parse-check" => a.parse_check = it.next(),
            other => {
                eprintln!("unknown arg: {other}");
                std::process::exit(2);
            }
        }
    }
    a
}

/// The offline gate: every line of an existing tape must deserialize into
/// TapeEvent and re-serialize BYTE-IDENTICALLY. Proves the Rust models are
/// wire-exact over real data before any live shadow run.
fn parse_check(path: &str) -> Result<()> {
    let f = std::fs::File::open(path).with_context(|| format!("open {path}"))?;
    let reader = std::io::BufReader::new(f);
    let (mut n, mut mismatches) = (0u64, 0u64);
    let mut lines_iter = reader.lines().peekable();
    while let Some(line) = lines_iter.next() {
        let line = line?;
        if line.is_empty() {
            continue;
        }
        n += 1;
        let ev: TapeEvent = match serde_json::from_str(&line) {
            Ok(ev) => ev,
            Err(e) => {
                if lines_iter.peek().is_none() {
                    println!("note: torn final line tolerated ({e})");
                    n -= 1;
                    continue;
                }
                anyhow::bail!("line {n}: parse failed: {e}\n{line}");
            }
        };
        let out = ev.to_json_line();
        if out != line {
            mismatches += 1;
            if mismatches <= 5 {
                println!("MISMATCH line {n}:\n  in : {line}\n  out: {out}");
            }
        }
    }
    println!(
        "{{\"file\":\"{path}\",\"lines\":{n},\"mismatches\":{mismatches},\"result\":\"{}\"}}",
        if mismatches == 0 { "PASS" } else { "FAIL" }
    );
    if mismatches > 0 {
        std::process::exit(1);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args();
    if let Some(path) = &args.parse_check {
        return parse_check(path);
    }

    let mut cfg = config::load_recorder_config(&args.config)?;
    if let Some(d) = args.data_dir {
        cfg.data_dir = d;
    }
    if let Some(s) = args.socket {
        cfg.socket_path = s;
    }
    if let Some(h) = args.health {
        cfg.health_path = h;
    }
    if let Some(k) = args.kalshi_poll_interval_s {
        cfg.kalshi_poll_interval_s = k;
    }
    let ntfy = if args.shadow || cfg.ntfy_topic.is_empty() {
        None
    } else {
        Some(cfg.ntfy_topic.clone())
    };

    let universe = config::load_universe(&cfg.registry_path)?;
    println!(
        "universe: {} kalshi tickers, {} pm tokens (registry {})",
        universe.kalshi_tickers.len(),
        universe.pm_tokens.len(),
        cfg.registry_path
    );

    let writer = JsonlWriter::new(&cfg.data_dir)?;
    let broadcaster = Broadcaster::new(MAX_BUFFER);
    let core = Arc::new(Core::new(writer, broadcaster.clone()));
    let liveness = Arc::new(health::Liveness::new(10.0));

    // socket server with welcome snapshots
    {
        let core_w = core.clone();
        let b = broadcaster.clone();
        let sock = cfg.socket_path.clone();
        tokio::spawn(async move {
            let welcome = move |register: &mut dyn FnMut(Vec<String>)| {
                core_w.with_snapshot_lines(register)
            };
            if let Err(e) = b.serve(&sock, welcome).await {
                eprintln!("[recorder] socket server died: {e}");
            }
        });
    }

    let pmus_catalog = Arc::new(pmus::PmusCatalog::new());
    let clob = Arc::new(pmintl::ClobRest::new());

    // PM-US universe from tags (credential-free public catalog)
    let mut pmus_slugs: Vec<String> = Vec::new();
    let mut registry_pmus = universe.pmus_slugs.clone();
    if !cfg.polymarket_us_tags.is_empty() {
        match pmus_catalog.markets_by_tags(&cfg.polymarket_us_tags).await {
            Ok(markets) => {
                pmus_slugs =
                    markets.iter().filter(|m| !m.closed).map(|m| m.slug.clone()).collect();
                let (open, closed) = pmus::drop_closed(&universe.pmus_slugs, &markets);
                if !closed.is_empty() {
                    println!(
                        "polymarket_us: -{} registry market(s) the tag listing reports CLOSED, \
                         not subscribed: {}{}",
                        closed.len(),
                        closed.iter().take(6).cloned().collect::<Vec<_>>().join(", "),
                        if closed.len() > 6 { " …" } else { "" }
                    );
                }
                registry_pmus = open;
            }
            Err(e) => eprintln!("[recorder] pmus catalog failed at startup: {e:#}"),
        }
    }
    // A REGISTRY market is subscribed whether or not the tag listing returns
    // it — see `Universe::pmus_slugs` for the four days that cost. One the
    // listing reports closed is dropped above. One the listing does not return
    // carries no metadata here, so it is exempt from close-eviction and a
    // closed one keeps a frozen book until the registry drops it. That is the
    // bounded cost: `/market/slug/{slug}` would say, at a request per market
    // on every startup, and not recording a market we hold costs more.
    {
        let known: std::collections::HashSet<&str> =
            pmus_slugs.iter().map(String::as_str).collect();
        let untagged: Vec<String> = registry_pmus
            .iter()
            .filter(|s| !known.contains(s.as_str()))
            .cloned()
            .collect();
        if !untagged.is_empty() {
            println!(
                "polymarket_us: +{} registry market(s) the tag listing did not return, \
                 subscribed anyway (no metadata, so they are exempt from close-eviction): {}{}",
                untagged.len(),
                untagged.iter().take(6).cloned().collect::<Vec<_>>().join(", "),
                if untagged.len() > 6 { " …" } else { "" }
            );
        }
        pmus_slugs = pmus::registry_first(&registry_pmus, &pmus_slugs);
        let streamed: usize = pmus::shards(&pmus_slugs, registry_pmus.len())
            .iter()
            .map(|s| s.len().min(pmus::WS_MARKET_CAP))
            .sum();
        if pmus_slugs.len() > streamed {
            eprintln!(
                "[recorder] WARNING polymarket_us: {} markets subscribed but each socket streams \
                 only its first {}; the last {} get one REST seed and then FREEZE. All {} \
                 registry market(s) are inside the caps",
                pmus_slugs.len(),
                pmus::WS_MARKET_CAP,
                pmus_slugs.len() - streamed,
                registry_pmus.len(),
            );
        }
    }

    let mut tasks = Vec::new();

    // Kalshi: WS with the READ-ONLY recorder key, else REST poll
    let infix = args
        .kalshi_cred_suffix
        .as_ref()
        .map(|s| format!("_{s}"))
        .unwrap_or_default();
    let rec_key_id = if args.kalshi_poll_only {
        None
    } else {
        config::load_credential_str(&format!("kalshi_recorder{infix}_api_key_id"))
    };
    let rec_key_pem = if args.kalshi_poll_only {
        None
    } else {
        config::load_credential(&format!("kalshi_recorder{infix}_private_key.pem"))
    };
    let signer = match (rec_key_id, rec_key_pem) {
        (Some(kid), Some(pem)) => Some(Arc::new(sign::KalshiSigner::new(kid, &pem)?)),
        _ => None,
    };
    let kalshi_catalog = Arc::new(kalshi::KalshiCatalog::new(signer.clone()));
    match signer {
        Some(signer) => {
            println!("kalshi: real-time WS (read-only key)");
            tasks.push(tokio::spawn(kalshi::ws_task(
                core.clone(),
                liveness.clone(),
                universe.kalshi_tickers.clone(),
                signer,
                kalshi_catalog.clone(),
            )));
        }
        None => {
            println!("kalshi: REST polling (no recorder credentials)");
            tasks.push(tokio::spawn(kalshi::poll_task(
                core.clone(),
                liveness.clone(),
                universe.kalshi_tickers.clone(),
                kalshi_catalog.clone(),
                cfg.kalshi_poll_interval_s,
            )));
        }
    }

    // Polymarket intl: public WS
    if !universe.pm_tokens.is_empty() {
        if cfg.record_polymarket_intl {
            tasks.push(tokio::spawn(pmintl::ws_task(
                core.clone(),
                liveness.clone(),
                universe.pm_tokens.clone(),
                clob.clone(),
            )));
        } else {
            // NOT a silent omission. `liveness.beat("polymarket-ws")` lives
            // inside ws_task, so skipping the spawn makes the feed ABSENT from
            // health.jsonl rather than stale — and a watchdog keying on feeds
            // PRESENT reads absent as healthy. Say it once, loudly, like
            // record/main.py does.
            println!(
                "polymarket INTL: OFF by config — {} token(s) NOT recorded, and \
                 `polymarket-ws` will be absent from {} (not stale, absent). INTL \
                 has no order path; re-enable with record_polymarket_intl: true in {}",
                universe.pm_tokens.len(),
                cfg.health_path,
                args.config
            );
        }
    }

    // Polymarket US: authed WS when the key exists, else REST poll.
    //
    // The suffix mirrors --kalshi-cred-suffix so a SHADOW can run on its own
    // key. Without it the shadow opens a second WS session on the very key the
    // live recorder holds, which is the contention the unit header warns about.
    //
    // NOTE: PM-US has no read-only key tier — any key is trade-capable. That is
    // acceptable here only because this binary has NO order code path: the only
    // endpoints it can reach are the Kalshi/PM market-data hosts and ntfy, and
    // it references no order route at all.
    let pm_infix = args
        .pmus_cred_suffix
        .as_ref()
        .map(|s| format!("_{s}"))
        .unwrap_or_default();
    if !pmus_slugs.is_empty() {
        let us_id = if args.pmus_poll_only {
            None
        } else {
            config::load_credential_str(&format!("polymarket_usa{pm_infix}_key_id"))
        };
        let us_key = if args.pmus_poll_only {
            None
        } else {
            config::load_credential_str(&format!("polymarket_usa{pm_infix}_private_key"))
        };
        match (us_id, us_key) {
            (Some(kid), Some(key)) => {
                let shards = pmus::shards(&pmus_slugs, registry_pmus.len());
                println!(
                    "polymarket_us: real-time WS {} markets on {} socket(s) (tags={:?})",
                    pmus_slugs.len(),
                    shards.len(),
                    cfg.polymarket_us_tags
                );
                let conns: Vec<String> = (0..shards.len())
                    .map(|i| match i {
                        0 => "polymarket_us-ws".to_owned(),
                        _ => format!("polymarket_us-ws#{i}"),
                    })
                    .collect();
                // All of them before any can beat, or the first one up would
                // report the venue healthy alone.
                conns.iter().for_each(|c| liveness.expect(c));
                for (slugs, conn) in shards.into_iter().zip(conns) {
                    tasks.push(tokio::spawn(pmus::ws_task(
                        core.clone(),
                        liveness.clone(),
                        slugs,
                        sign::PmusSigner::new(kid.clone(), &key)?,
                        pmus_catalog.clone(),
                        conn,
                    )));
                }
            }
            _ => {
                println!(
                    "polymarket_us: REST polling {} markets (tags={:?})",
                    pmus_slugs.len(),
                    cfg.polymarket_us_tags
                );
                tasks.push(tokio::spawn(pmus::poll_task(
                    core.clone(),
                    liveness.clone(),
                    pmus_slugs.clone(),
                    pmus_catalog.clone(),
                    args.pmus_poll_interval_s,
                )));
            }
        }
    }

    // health + 30s rebroadcast heal
    tasks.push(tokio::spawn(health::health_task(
        liveness.clone(),
        core.clone(),
        cfg.health_path.clone(),
        ntfy,
        30.0,
    )));

    // universe maintenance: evict closed/resolved books so the 30s
    // rebroadcast stops re-feeding frozen books (2026-07-20 review)
    {
        let core = core.clone();
        let kalshi_catalog = kalshi_catalog.clone();
        let clob = clob.clone();
        let kalshi_tickers = universe.kalshi_tickers.clone();
        let pm_tokens = universe.pm_tokens.clone();
        tasks.push(tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1800)).await;
                let poll = kalshi_catalog.statuses(&kalshi_tickers).await;
                if let Some(first) = poll.errors.first() {
                    eprintln!(
                        "[recorder] kalshi status poll: {} of {} ticker(s) unanswered ({} batch(es) \
                         failed every attempt, first: {first}); they are neither evicted nor \
                         restored this cycle",
                        poll.unanswered.len(),
                        kalshi_tickers.len(),
                        poll.errors.len()
                    );
                }
                kalshi::apply_status_poll(&core, &kalshi_tickers, &poll);
                // No symmetry available here: `closed_tokens` reports only the
                // closed ones, so a token's absence is not a statement that it
                // is live. Polymarket eviction stays one-way — and pmintl's
                // sweep does not consult it yet either.
                if let Ok(closed) = clob.closed_tokens(&pm_tokens).await {
                    for tok in closed {
                        core.evict_book(Venue::Polymarket, &tok, "gamma: closed");
                    }
                }
            }
        }));
    }

    println!(
        "arb-recorder up: data_dir={} socket={} health={}{}",
        cfg.data_dir,
        cfg.socket_path,
        cfg.health_path,
        if args.shadow { " [SHADOW]" } else { "" }
    );

    // run until killed; heartbeat with gap counter for the shadow gate
    let core_hb = core.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            println!("[hb] gaps={} dropped_composite={} subscribers={}", core_hb.gap_count(),
                     crate::core::dropped_composite(),
                     core_hb.broadcaster.subscriber_count());
        }
    });
    for t in tasks {
        let _ = t.await;
    }
    Ok(())
}
