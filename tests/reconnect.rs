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

#[tokio::test]
async fn an_error_reply_between_timeouts_resets_the_stall_count() {
    let _serial = SERIAL.lock().await;
    let recorded = support::recorded();
    let gauge = "yadgar_reconnectwrongtype_cache_connected";
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = connected(&proxy, "reconnectwrongtype", 150).await;
    let key = support::key(&support::ns("reconnectwrongtype"));

    // STALL_LIMIT - 1 timeouts, a WRONGTYPE error reply (redis rates it
    // `Extension`, not `Server`), then STALL_LIMIT - 1 more: the error
    // reply is a reply, so the connection is kept.
    for round in 0..2 {
        proxy.hold("MGET");
        for _ in 1..STALL_LIMIT {
            assert_eq!(cache.get(&key, Bound::Timeout).await, Lookup::Error);
        }
        proxy.release();
        if round == 0 {
            // Let the held commands' late replies drain before the proxy
            // answers the next one itself.
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(recorded.gauge(gauge), Some(0.0), "a timeout sets 0");
            proxy.refuse_next("MGET");
            assert_eq!(cache.get(&key, Bound::Timeout).await, Lookup::Error);
            assert_eq!(recorded.gauge(gauge), Some(1.0), "an error reply sets 1");
        }
    }
    assert!(is_ready(&cache).await, "the connection was marked down");
    assert_eq!(proxy.accepted(), 1);
}

/// Connects with a 900 ms timeout (a 600 ms response timeout), waits out the
/// cadence so a redial after a loss starts at once, and makes the open
/// connection half-open.
async fn half_open_after_the_cadence(proxy: &Proxy, ns: &str) -> Cache {
    let cache = connected(proxy, ns, 900).await;
    tokio::time::sleep(Duration::from_millis(5_200)).await;
    proxy.half_open();
    cache
}

#[tokio::test]
async fn a_late_timeout_on_a_replaced_connection_leaves_the_new_one_up() {
    let _serial = SERIAL.lock().await;
    let recorded = support::recorded();
    let gauge = "yadgar_reconnectlatestall_cache_connected";
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = half_open_after_the_cadence(&proxy, "reconnectlatestall").await;
    let key = support::key(&support::ns("reconnectlatestall"));

    // Three calls time out at 0.6 s and mark the connection down; the
    // warm-up swaps in a new one at once. A fourth call, sent at 0.3 s on the
    // old connection, times out at 0.9 s: late, on a replaced connection.
    let late = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        cache.get(&key, Bound::Timeout).await
    };
    let (a, b, c, d) = tokio::join!(
        cache.get(&key, Bound::Timeout),
        cache.get(&key, Bound::Timeout),
        cache.get(&key, Bound::Timeout),
        late
    );
    assert_eq!([a, b, c, d], [const { Lookup::Error }; 4]);
    assert_eq!(proxy.accepted(), 2, "one redial");
    assert!(
        is_ready(&cache).await,
        "the late timeout marked the new one down"
    );
    assert_eq!(recorded.gauge(gauge), Some(1.0), "the late timeout set 0");

    // The late timeout did not count on the new connection, and the new
    // connection starts from zero: STALL_LIMIT - 1 timeouts keep it.
    proxy.half_open();
    for _ in 1..STALL_LIMIT {
        assert_eq!(cache.get(&key, Bound::Timeout).await, Lookup::Error);
    }
    assert!(is_ready(&cache).await, "the new connection was marked down");
    assert_eq!(proxy.accepted(), 2);
}

#[tokio::test]
async fn a_late_loss_on_a_replaced_connection_leaves_the_new_one_up() {
    let _serial = SERIAL.lock().await;
    let recorded = support::recorded();
    let gauge = "yadgar_reconnectlatelost_cache_connected";
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = half_open_after_the_cadence(&proxy, "reconnectlatelost").await;
    let key = support::key(&support::ns("reconnectlatelost"));

    // As above, but at 0.75 s, after the swap, the old connection is cut, so
    // the call in flight on it fails as a lost connection.
    let late = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        cache.get(&key, Bound::Timeout).await
    };
    let cut = async {
        tokio::time::sleep(Duration::from_millis(750)).await;
        assert!(is_ready(&cache).await, "no swap before the cut");
        proxy.cut_half_open();
    };
    let (a, b, c, d, ()) = tokio::join!(
        cache.get(&key, Bound::Timeout),
        cache.get(&key, Bound::Timeout),
        cache.get(&key, Bound::Timeout),
        late,
        cut
    );
    assert_eq!([a, b, c, d], [const { Lookup::Error }; 4]);
    assert_eq!(proxy.accepted(), 2, "one redial");
    assert!(
        is_ready(&cache).await,
        "the late loss marked the new one down"
    );
    assert_eq!(recorded.gauge(gauge), Some(1.0), "the late loss set 0");
    assert_eq!(cache.get(&key, Bound::Timeout).await, Lookup::Miss);
}
