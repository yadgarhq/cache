//! `yadgar_<ns>_cache_*` carries exactly the expected counts per result.

mod support;

use yadgar_cache::{Bound, Cache, Lookup};

#[tokio::test]
async fn rank_counts_hits_misses_and_writes_per_result() {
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
