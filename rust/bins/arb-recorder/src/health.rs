//! Per-CONNECTION liveness + health.jsonl + 30s snapshot rebroadcast —
//! mirrors LivenessTracker/health_task in record/recorder.py (quiet markets
//! are healthy; silent connections are not).

use crate::core::Core;
use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub struct Liveness {
    stale_after: Duration,
    inner: Mutex<LivenessInner>,
}

#[derive(Default)]
struct LivenessInner {
    expected: Vec<(String, Instant)>,
    last: HashMap<String, Instant>,
    stale_seconds: HashMap<String, f64>,
}

impl Liveness {
    pub fn new(stale_after_s: f64) -> Self {
        Self {
            stale_after: Duration::from_secs_f64(stale_after_s),
            inner: Mutex::new(LivenessInner::default()),
        }
    }

    /// Declare a socket before it first connects. Until it has beaten, its venue
    /// key is withheld, which the trader reads as stale; past three stale windows
    /// it is reported stale, so the alert and the stale-seconds count see it.
    pub fn expect(&self, conn: &str) {
        self.inner.lock().expect("liveness lock").expected.push((conn.to_owned(), Instant::now()));
    }

    pub fn beat(&self, conn: &str) {
        self.inner.lock().expect("liveness lock").last.insert(conn.to_owned(), Instant::now());
    }

    pub fn check(&self) -> HashMap<String, bool> {
        let mut inner = self.inner.lock().expect("liveness lock");
        let now = Instant::now();
        let stale_after = self.stale_after;
        // `venue-ws#1` is a further socket of `venue-ws`: the venue key is
        // stale when any of its sockets is.
        let venue = |c: &str| c.split('#').next().unwrap_or(c).to_owned();
        let mut statuses: HashMap<String, bool> = HashMap::new();
        for (c, t) in &inner.last {
            *statuses.entry(venue(c)).or_insert(false) |= now.duration_since(*t) > stale_after;
        }
        let mut withheld = Vec::new();
        for (c, since) in &inner.expected {
            if !inner.last.contains_key(c) {
                if now.duration_since(*since) > stale_after * 3 {
                    statuses.insert(venue(c), true);
                } else {
                    withheld.push(venue(c));
                }
            }
        }
        for v in withheld {
            if statuses.get(&v) != Some(&true) {
                statuses.remove(&v);
            }
        }
        for (conn, stale) in &statuses {
            if *stale {
                *inner.stale_seconds.entry(conn.clone()).or_insert(0.0) += 1.0;
            }
        }
        statuses
    }

    pub fn stale_seconds(&self) -> HashMap<String, f64> {
        self.inner.lock().expect("liveness lock").stale_seconds.clone()
    }
}

pub async fn health_task(
    liveness: Arc<Liveness>,
    core: Arc<Core>,
    health_path: String,
    ntfy_topic: Option<String>,
    resync_every_s: f64,
) {
    let client = reqwest::Client::new();
    let mut alerted: std::collections::HashSet<String> = Default::default();
    let mut since_resync = 0.0f64;
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        since_resync += 1.0;
        if since_resync >= resync_every_s {
            since_resync = 0.0;
            core.rebroadcast_snapshots();
        }
        let status = liveness.check();
        for (conn, stale) in &status {
            if *stale && !alerted.contains(conn) {
                alerted.insert(conn.clone());
                if let Some(topic) = &ntfy_topic {
                    let _ = client
                        .post(format!("https://ntfy.sh/{topic}"))
                        .body(format!("arbbot recorder-rs: feed '{conn}' stale"))
                        .send()
                        .await;
                }
            } else if !*stale {
                alerted.remove(conn);
            }
        }
        let line = serde_json::json!({
            "ts": std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs_f64())
                .unwrap_or(0.0),
            "stale": status,
            "stale_seconds_total": liveness.stale_seconds(),
        });
        if let Ok(mut f) =
            std::fs::OpenOptions::new().create(true).append(true).open(&health_path)
        {
            let _ = writeln!(f, "{line}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The trader reads one key per venue and treats an absent one as stale, so
    /// a venue fed by several sockets must not let a live one speak for a dead one.
    #[test]
    fn a_venue_key_waits_for_every_socket_and_goes_stale_with_any() {
        let l = Liveness::new(0.5);
        l.expect("v-ws");
        l.expect("v-ws#1");
        l.beat("v-ws");
        l.beat("other-ws");
        let first = l.check();
        assert_eq!(first.get("v-ws"), None, "one socket has never connected");
        assert_eq!(first.get("other-ws"), Some(&false));

        l.beat("v-ws#1");
        assert_eq!(l.check().get("v-ws"), Some(&false));
        assert_eq!(l.check().get("v-ws#1"), None, "only the venue key is published");

        std::thread::sleep(Duration::from_millis(700));
        l.beat("v-ws");
        assert_eq!(l.check().get("v-ws"), Some(&true), "socket #1 went quiet");
        assert_eq!(l.stale_seconds().get("v-ws"), Some(&1.0));
    }

    /// A socket that never connects must page like a dead one, not only be withheld.
    #[test]
    fn a_socket_that_never_connects_reads_stale_after_the_grace() {
        let l = Liveness::new(0.1);
        l.expect("v-ws");
        l.expect("v-ws#1");
        l.beat("v-ws");
        assert_eq!(l.check().get("v-ws"), None, "inside the grace");
        std::thread::sleep(Duration::from_millis(400));
        l.beat("v-ws");
        assert_eq!(l.check().get("v-ws"), Some(&true), "#1 never connected");
        assert_eq!(l.stale_seconds().get("v-ws"), Some(&1.0));
    }
}
