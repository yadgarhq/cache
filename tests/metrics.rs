//! `yadgar_<ns>_cache_*` carries exactly the expected counts per result.

mod support;

use yadgar_cache::{Bound, Cache, Lookup};

/// The recorder zeroes what a snapshot reads, so the tests in this binary
/// run one at a time: a gauge is read right after the event under test.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `connected` is never set before the first dial or call, 0 after a failed
/// dial and 1 after a call reached Valkey.
#[tokio::test]
async fn connected_is_zero_after_a_fault_and_one_after_a_reply() {
    let _serial = SERIAL.lock().await;
    let recorded = support::recorded();
    let gauge = "yadgar_gaugecheck_cache_connected";
    let ns = support::ns("gaugecheck");
    let k1 = support::key(&ns);
    assert_eq!(recorded.gauge(gauge), None);

    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr");
    let cold = Cache::new(
        ns.clone(),
        support::settings(1_000, 64),
        support::hop(&closed.to_string()),
    );
    assert_eq!(cold.get(&k1, Bound::Timeout).await, Lookup::Error);
    // A call's fault only warns; the warm-up's failed dial sets the 0.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    drop(cold);
    assert_eq!(recorded.gauge(gauge), Some(0.0), "a failed connect sets 0");

    let live = Cache::new(
        ns,
        support::settings(1_000, 64),
        support::hop(&support::valkey()),
    );
    live.ready().await;
    // Read (and so zero) what the connect set, so the next 1 is the call's.
    recorded.gauge(gauge);
    assert_eq!(live.get(&k1, Bound::Timeout).await, Lookup::Miss);
    assert_eq!(recorded.gauge(gauge), Some(1.0), "a reply sets 1");
}

#[tokio::test]
async fn rank_counts_hits_misses_and_writes_per_result() {
    let _serial = SERIAL.lock().await;
    let recorded = support::recorded();
    let ns = support::ns("rank");
    let cache = Cache::new(
        ns.clone(),
        support::settings(1_000, 64),
        support::hop(&support::valkey()),
    );
    cache.ready().await;
    let keys = support::keys(&ns, 5);

    // Writes: 2 ok, 1 too large.
    let outcome = cache
        .put_many(vec![
            (keys[0].clone(), b"a".to_vec()),
            (keys[1].clone(), b"b".to_vec()),
            (keys[2].clone(), vec![0; 65]),
        ])
        .await;
    assert_eq!((outcome.ok, outcome.too_large), (2, 1));
    // Reads: 2 hits, 3 misses in one call; 1 more hit in a second call.
    let got = cache.get_many(&keys, Bound::Timeout).await;
    assert_eq!(
        got.iter().filter(|l| matches!(l, Lookup::Hit(_))).count(),
        2
    );
    assert_eq!(
        cache.get(&keys[0], Bound::Timeout).await,
        Lookup::Hit(b"a".to_vec())
    );

    let lookups = "yadgar_rank_cache_lookups_total";
    let writes = "yadgar_rank_cache_writes_total";
    let calls = "yadgar_rank_cache_call_seconds";
    assert_eq!(recorded.counter(lookups, "result", "hit"), 3);
    assert_eq!(recorded.counter(lookups, "result", "miss"), 3);
    assert_eq!(recorded.counter(lookups, "result", "error"), 0);
    assert_eq!(recorded.counter(lookups, "result", "skipped"), 0);
    assert_eq!(recorded.counter(writes, "result", "ok"), 2);
    assert_eq!(recorded.counter(writes, "result", "too_large"), 1);
    assert_eq!(recorded.counter(writes, "result", "error"), 0);
    assert_eq!(recorded.samples(calls, "op", "get"), 2);
    assert_eq!(recorded.samples(calls, "op", "put"), 1);
}

/// An epoch value that is not a token is a fault, but Valkey answered: the
/// `connected` gauge stays 1.
#[tokio::test]
async fn a_bad_epoch_value_leaves_connected_at_one() {
    let _serial = SERIAL.lock().await;
    let recorded = support::recorded();
    let gauge = "yadgar_gaugeepoch_cache_connected";
    let ns = support::ns("gaugeepoch");
    let (vocab, epoch_key) = support::absent_epoch(&ns, "vocab").await;
    let _: () = redis::AsyncCommands::set(&mut support::raw().await, &epoch_key, vec![7u8; 17])
        .await
        .expect("SET");
    let cache = Cache::new(
        ns.clone(),
        support::settings(1_000, 64),
        support::hop(&support::valkey()),
    );
    cache.ready().await;
    recorded.gauge(gauge);
    let k1 = support::key(&ns);

    let (got, _) = cache
        .get_many_at_epoch(&vocab, std::slice::from_ref(&k1), Bound::Timeout)
        .await;
    assert_eq!(got, vec![Lookup::Error]);
    assert_eq!(recorded.gauge(gauge), Some(1.0), "Valkey was reached");
}
