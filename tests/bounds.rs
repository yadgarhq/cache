//! Bounds: the per-entry size cap (N7: it caps the PAYLOAD), the caller's
//! bound, and the per-call timeout against a server that stops answering.

mod support;

use std::time::{Duration, Instant};

use support::proxy::Proxy;
use yadgar_cache::{Bound, Cache, Lookup};

const MAX: u64 = 64;

#[tokio::test]
async fn a_payload_of_exactly_max_entry_bytes_is_written() {
    let recorded = support::recorded();
    let cache = Cache::new(
        support::ns("boundsfit"),
        support::settings(1_000, MAX),
        support::hop(&support::valkey()),
    );
    cache.ready().await;
    let k1 = support::key(&support::ns("boundsfit"));
    // The stored value is the payload plus the 2-byte envelope header; the
    // cap is on the payload alone.
    let payload = vec![b'x'; MAX as usize];

    let outcome = cache.put_many(vec![(k1.clone(), payload.clone())]).await;

    assert_eq!((outcome.ok, outcome.too_large), (1, 0));
    assert_eq!(cache.get(&k1, Bound::Timeout).await, Lookup::Hit(payload));
    assert_eq!(
        recorded.counter("yadgar_boundsfit_cache_writes_total", "result", "too_large"),
        0
    );
}

#[tokio::test]
async fn a_payload_one_byte_over_max_entry_bytes_is_not_written() {
    let recorded = support::recorded();
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = Cache::new(
        support::ns("boundslarge"),
        support::settings(1_000, MAX),
        support::hop(&proxy.addr()),
    );
    cache.ready().await;
    let k1 = support::key(&support::ns("boundslarge"));
    let before = proxy.commands().len();

    let outcome = cache
        .put_many(vec![(k1.clone(), vec![b'x'; MAX as usize + 1])])
        .await;

    assert_eq!((outcome.ok, outcome.too_large, outcome.error), (0, 1, 0));
    assert_eq!(proxy.commands().len(), before, "nothing was sent");
    assert_eq!(
        recorded.counter(
            "yadgar_boundslarge_cache_writes_total",
            "result",
            "too_large"
        ),
        1
    );
    assert_eq!(cache.get(&k1, Bound::Timeout).await, Lookup::Miss);
}

#[tokio::test]
async fn a_bound_with_no_time_left_skips_and_sends_nothing() {
    let recorded = support::recorded();
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = Cache::new(
        support::ns("boundsskip"),
        support::settings(1_000, MAX),
        support::hop(&proxy.addr()),
    );
    cache.ready().await;
    let keys = support::keys(&support::ns("boundsskip"), 3);
    let before = proxy.commands().len();

    let got = cache.get_many(&keys, Bound::Until(Instant::now())).await;

    assert_eq!(got, vec![Lookup::Skipped; 3]);
    assert_eq!(proxy.commands().len(), before, "nothing was sent");
    assert_eq!(
        recorded.counter("yadgar_boundsskip_cache_lookups_total", "result", "skipped"),
        3
    );
}

#[tokio::test]
async fn a_stalled_server_answers_error_within_the_timeout() {
    let recorded = support::recorded();
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = Cache::new(
        support::ns("boundsstall"),
        support::settings(25, MAX),
        support::hop(&proxy.addr()),
    );
    cache.ready().await;
    let keys = support::keys(&support::ns("boundsstall"), 2);
    proxy.stall();

    let start = Instant::now();
    let got = cache.get_many(&keys, Bound::Timeout).await;
    let took = start.elapsed();

    assert_eq!(got, vec![Lookup::Error; 2]);
    // The manager's response budget is two thirds of TIMEOUT_MS (Connection),
    // so a stall is reported at that budget, never before it, and always
    // inside TIMEOUT_MS plus the scheduling slack the plan allows.
    assert!(
        took >= Duration::from_millis(25) * 2 / 3,
        "returned after {took:?}"
    );
    assert!(
        took < Duration::from_millis(25 + 200),
        "returned after {took:?}"
    );
    assert_eq!(
        recorded.counter("yadgar_boundsstall_cache_lookups_total", "result", "error"),
        2
    );
}

#[tokio::test]
async fn a_caller_bound_shorter_than_the_timeout_wins() {
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = Cache::new(
        support::ns("boundscaller"),
        support::settings(1_000, MAX),
        support::hop(&proxy.addr()),
    );
    cache.ready().await;
    let keys = support::keys(&support::ns("boundscaller"), 1);
    proxy.stall();

    let start = Instant::now();
    let got = cache
        .get_many(&keys, Bound::Until(start + Duration::from_millis(30)))
        .await;
    let took = start.elapsed();

    assert_eq!(got, vec![Lookup::Error]);
    assert!(took >= Duration::from_millis(30), "returned after {took:?}");
    assert!(
        took < Duration::from_millis(30 + 200),
        "returned after {took:?}"
    );
}

/// Pins the manager's response budget at two thirds of TIMEOUT_MS. At 300 ms
/// a stall is reported at 200 ms by the inner budget; a factor of 1.0 would
/// report it at the outer 300 ms.
#[tokio::test]
async fn a_stall_is_reported_by_the_two_thirds_response_budget() {
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = Cache::new(
        support::ns("boundsinner"),
        support::settings(300, MAX),
        support::hop(&proxy.addr()),
    );
    cache.ready().await;
    let keys = support::keys(&support::ns("boundsinner"), 1);
    proxy.stall();

    let start = Instant::now();
    let got = cache.get_many(&keys, Bound::Timeout).await;
    let took = start.elapsed();

    assert_eq!(got, vec![Lookup::Error]);
    assert!(
        took >= Duration::from_millis(200),
        "returned after {took:?}"
    );
    assert!(took < Duration::from_millis(280), "returned after {took:?}");
}

/// A write against a stalled server ends within its bound, as an error that
/// is counted and dropped.
#[tokio::test]
async fn a_stalled_write_ends_within_the_timeout() {
    let recorded = support::recorded();
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = Cache::new(
        support::ns("boundsput"),
        support::settings(25, MAX),
        support::hop(&proxy.addr()),
    );
    cache.ready().await;
    let k1 = support::key(&support::ns("boundsput"));
    proxy.stall();

    let start = Instant::now();
    let outcome = cache.put_many(vec![(k1, b"P".to_vec())]).await;
    let took = start.elapsed();

    assert_eq!((outcome.ok, outcome.error), (0, 1));
    assert!(
        took < Duration::from_millis(25 + 200),
        "returned after {took:?}"
    );
    assert_eq!(
        recorded.counter("yadgar_boundsput_cache_writes_total", "result", "error"),
        1
    );
}
