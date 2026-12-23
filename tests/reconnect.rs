//! After the first connect, a call still never dials (yaadgaar 1119, N1): a
//! lost connection makes every call answer `Error` at once, and only the
//! warm-up redials, at most once per 5 s. A peer that stops answering without
//! a reset (half-open) is marked down after `STALL_LIMIT` consecutive
//! timeouts, and the warm-up redials it (N2).

mod support;

use std::time::{Duration, Instant};

use support::proxy::Proxy;
use yadgar_cache::{Bound, Cache, Lookup};

/// The recorder zeroes what a snapshot reads, so the tests in this binary
/// run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The library's `STALL_LIMIT`: consecutive timeouts that mark a connection
/// down.
const STALL_LIMIT: usize = 3;

/// Well under any caller bound these tests use: a call that answers within
/// it did not wait on a dial or a reply.
const AT_ONCE: Duration = Duration::from_millis(30);

async fn connected(proxy: &Proxy, ns: &str, timeout_ms: u64) -> Cache {
    let cache = Cache::new(
        support::ns(ns),
        support::settings(timeout_ms, 1_024),
        support::hop(&proxy.addr()),
    );
    tokio::time::timeout(Duration::from_secs(5), cache.ready())
        .await
        .expect("the warm-up connects");
    cache
}

/// Whether `ready` resolves within a short wait, that is, whether the cache
/// holds a connection now.
async fn is_ready(cache: &Cache) -> bool {
    tokio::time::timeout(Duration::from_millis(50), cache.ready())
        .await
        .is_ok()
}

#[tokio::test]
async fn a_lost_connection_is_redialled_only_by_the_warm_up_at_its_cadence() {
    let _serial = SERIAL.lock().await;
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = connected(&proxy, "reconnectlost", 200).await;
    let ns = support::ns("reconnectlost");
    let keys = support::keys(&ns, 2);
    assert_eq!(
        cache.get_many(&keys, Bound::Timeout).await,
        vec![Lookup::Miss; 2]
    );
    assert_eq!(proxy.accepted(), 1);

    proxy.kill();
    let killed_at = Instant::now();
    // Two seconds of calls: each answers at once, and none dials.
    while killed_at.elapsed() < Duration::from_secs(2) {
        let start = Instant::now();
        assert_eq!(
            cache.get_many(&keys, Bound::Timeout).await,
            vec![Lookup::Error; 2]
        );
        assert!(start.elapsed() < AT_ONCE, "a call waited on a dial");
        let outcome = cache.put_many(vec![(keys[0].clone(), b"P".to_vec())]).await;
        assert_eq!(outcome.error, 1);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(proxy.accepted(), 1, "a call dialled");
    assert!(!is_ready(&cache).await, "the lost connection is still held");

    // The warm-up redials once per 5 s: once by 7 s after the loss.
    tokio::time::sleep(Duration::from_secs(7).saturating_sub(killed_at.elapsed())).await;
    assert_eq!(proxy.accepted(), 2, "one redial, by the warm-up");

    proxy.revive();
    tokio::time::timeout(Duration::from_secs(7), cache.ready())
        .await
        .expect("the warm-up reconnects at its next redial");
    assert_eq!(proxy.accepted(), 3);
    assert_eq!(
        cache.get_many(&keys, Bound::Timeout).await,
        vec![Lookup::Miss; 2]
    );
}

#[tokio::test]
async fn a_half_open_connection_is_marked_down_after_the_stall_limit() {
    let _serial = SERIAL.lock().await;
    let recorded = support::recorded();
    let gauge = "yadgar_reconnecthalf_cache_connected";
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = connected(&proxy, "reconnecthalf", 150).await;
    let ns = support::ns("reconnecthalf");
    let key = support::key(&ns);
    assert_eq!(cache.get(&key, Bound::Timeout).await, Lookup::Miss);

    proxy.half_open();
    for n in 1..=STALL_LIMIT {
        let start = Instant::now();
        assert_eq!(cache.get(&key, Bound::Timeout).await, Lookup::Error);
        assert!(
            start.elapsed() >= Duration::from_millis(90),
            "timeout {n} came back before the response timeout"
        );
    }
    assert_eq!(recorded.gauge(gauge), Some(0.0), "a timeout sets 0");
    assert!(!is_ready(&cache).await, "the half-open connection is held");
    let start = Instant::now();
    assert_eq!(cache.get(&key, Bound::Timeout).await, Lookup::Error);
    assert!(start.elapsed() < AT_ONCE, "a call waited on the dead peer");
    assert_eq!(proxy.accepted(), 1, "a call dialled");

    // The warm-up redials; the new connection answers.
    tokio::time::timeout(Duration::from_secs(7), cache.ready())
        .await
        .expect("the warm-up redials the half-open connection");
    assert_eq!(proxy.accepted(), 2);
    recorded.gauge(gauge);
    assert_eq!(cache.get(&key, Bound::Timeout).await, Lookup::Miss);
    assert_eq!(recorded.gauge(gauge), Some(1.0), "a reply sets 1");
}

#[tokio::test]
async fn a_reply_between_timeouts_resets_the_stall_count() {
    let _serial = SERIAL.lock().await;
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = connected(&proxy, "reconnectreset", 150).await;
    let ns = support::ns("reconnectreset");
    let key = support::key(&ns);

    // STALL_LIMIT - 1 timeouts, a reply, then STALL_LIMIT - 1 more: never
    // STALL_LIMIT in a row, so the connection is kept.
    for _ in 0..2 {
        proxy.hold("MGET");
        for _ in 1..STALL_LIMIT {
            assert_eq!(cache.get(&key, Bound::Timeout).await, Lookup::Error);
        }
        proxy.release();
        assert_eq!(cache.get(&key, Bound::Timeout).await, Lookup::Miss);
    }
    assert!(is_ready(&cache).await, "the connection was marked down");
    assert_eq!(proxy.accepted(), 1);
}
