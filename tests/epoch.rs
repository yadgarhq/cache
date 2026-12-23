//! Epochs (C4): random tokens read in the same `MGET` as the entries, minted
//! with `SET NX GET`, bumped with `SET`; eviction never revalidates an entry.

mod support;

use std::collections::HashSet;
use std::time::{Duration, Instant};

use support::proxy::Proxy;
use yadgar_cache::{Bound, Cache, CacheFault, Epoch, Lookup};

fn cache(ns: &str, addr: &str, timeout_ms: u64) -> Cache {
    Cache::new(
        support::ns(ns),
        support::settings(timeout_ms, 1_024),
        support::hop(addr),
    )
}

#[test]
fn an_epoch_name_follows_the_kind_charset() {
    assert!(Epoch::new("vocab").is_ok());
    assert!(Epoch::new("batch_get_tags2").is_ok());
    for bad in ["", "Vocab", "1vocab", "vo-cab", "vo:cab", &"a".repeat(33)] {
        let err = Epoch::new(bad).expect_err(bad);
        assert!(err.to_string().contains("epoch"), "{err}");
    }
}

#[tokio::test]
async fn an_absent_epoch_is_all_miss_and_mints_a_sixteen_byte_token() {
    let ns = support::ns("epochmint");
    let (vocab, epoch_key) = support::absent_epoch(&ns, "vocab").await;
    let cache = cache("epochmint", &support::valkey(), 1_000);
    cache.ready().await;
    let keys = support::keys(&ns, 3);

    let (got, token) = cache.get_many_at_epoch(&vocab, &keys, Bound::Timeout).await;

    assert_eq!(got, vec![Lookup::Miss; 3]);
    let token = token.expect("a token is returned");
    let stored = support::raw_get(&epoch_key)
        .await
        .expect("epoch key exists");
    assert_eq!(stored.len(), 16);
    assert_eq!(stored.as_slice(), token.as_bytes().as_slice());
    let pttl: i64 = redis::AsyncCommands::pttl(&mut support::raw().await, &epoch_key)
        .await
        .expect("PTTL");
    assert_eq!(pttl, -1, "the epoch key carries no TTL");
}

#[tokio::test]
async fn a_put_at_the_token_hits_with_one_mget_carrying_the_epoch_key() {
    let ns = support::ns("epochhit");
    let (vocab, epoch_key) = support::absent_epoch(&ns, "vocab").await;
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = cache("epochhit", &proxy.addr(), 1_000);
    cache.ready().await;
    let k1 = support::key(&ns);
    let one = std::slice::from_ref(&k1);

    let (_, token) = cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
    let token = token.expect("token");
    let outcome = cache
        .put_many_at(token, vec![(k1.clone(), b"P".to_vec())])
        .await;
    assert_eq!(outcome.ok, 1);

    let before = proxy.calls().len();
    let (got, again) = cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
    let sent = proxy.calls()[before..].to_vec();

    assert_eq!(got, vec![Lookup::Hit(b"P".to_vec())]);
    assert_eq!(again, Some(token));
    assert_eq!(
        sent,
        vec![vec!["MGET".to_owned(), epoch_key, k1.as_str().to_owned()]],
        "one MGET carrying the epoch key and the entry together"
    );
}

#[tokio::test]
async fn a_bump_makes_the_entry_stale_under_a_new_token() {
    let ns = support::ns("epochbump");
    let (vocab, _) = support::absent_epoch(&ns, "vocab").await;
    let cache = cache("epochbump", &support::valkey(), 1_000);
    cache.ready().await;
    let k1 = support::key(&ns);
    let one = std::slice::from_ref(&k1);
    let (_, t) = cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
    let t = t.expect("token");
    cache
        .put_many_at(t, vec![(k1.clone(), b"P".to_vec())])
        .await;

    let recorded = support::recorded();
    let bumps = "yadgar_epochbump_cache_epoch_bumps_total";
    let before = recorded.counter_total(bumps);
    cache.bump_epoch(&vocab).await.expect("bump");

    let (got, t2) = cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
    assert_eq!(got, vec![Lookup::Stale]);
    assert_ne!(t2.expect("token"), t);
    assert_eq!(
        recorded.counter_total(bumps),
        before + 1,
        "epoch_bumps_total rises by 1"
    );
}

#[tokio::test]
async fn a_deleted_epoch_never_revalidates_an_entry() {
    let ns = support::ns("epochevict");
    let (vocab, epoch_key) = support::absent_epoch(&ns, "vocab").await;
    let cache = cache("epochevict", &support::valkey(), 1_000);
    cache.ready().await;
    let k1 = support::key(&ns);
    let one = std::slice::from_ref(&k1);
    let (_, t) = cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
    let t = t.expect("token");
    cache
        .put_many_at(t, vec![(k1.clone(), b"P".to_vec())])
        .await;
    assert_eq!(
        cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await.0,
        vec![Lookup::Hit(b"P".to_vec())]
    );

    let mut seen = HashSet::from([*t.as_bytes()]);
    for cycle in 0..=1_000 {
        let _: () = redis::AsyncCommands::del(&mut support::raw().await, &epoch_key)
            .await
            .expect("DEL");
        let (got, fresh) = cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
        assert_eq!(got, vec![Lookup::Miss], "cycle {cycle}: an absent epoch");
        let fresh = fresh.expect("a fresh token");
        assert!(
            seen.insert(*fresh.as_bytes()),
            "cycle {cycle}: a token repeated"
        );
        let (got, _) = cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
        assert_eq!(
            got,
            vec![Lookup::Stale],
            "cycle {cycle}: never served again"
        );
    }
}

#[tokio::test]
async fn plain_and_epoch_entries_never_serve_each_other() {
    let ns = support::ns("epochplain");
    let (vocab, _) = support::absent_epoch(&ns, "vocab").await;
    let cache = cache("epochplain", &support::valkey(), 1_000);
    cache.ready().await;
    let plain = support::key(&ns);
    let at_epoch = support::key(&ns);
    let (_, t) = cache
        .get_many_at_epoch(&vocab, std::slice::from_ref(&plain), Bound::Timeout)
        .await;
    cache
        .put_many(vec![(plain.clone(), b"plain".to_vec())])
        .await;
    cache
        .put_many_at(
            t.expect("token"),
            vec![(at_epoch.clone(), b"epoch".to_vec())],
        )
        .await;

    let both = [plain, at_epoch];
    let (at, _) = cache.get_many_at_epoch(&vocab, &both, Bound::Timeout).await;
    assert_eq!(
        at[0],
        Lookup::Miss,
        "a plain entry is not served at an epoch"
    );
    assert_eq!(at[1], Lookup::Hit(b"epoch".to_vec()));
    let flat = cache.get_many(&both, Bound::Timeout).await;
    assert_eq!(flat[0], Lookup::Hit(b"plain".to_vec()));
    assert_eq!(flat[1], Lookup::Miss, "an epoch entry is not served plain");
}

#[tokio::test]
async fn an_epoch_that_is_not_sixteen_bytes_serves_nothing() {
    let ns = support::ns("epochbad");
    let (vocab, epoch_key) = support::absent_epoch(&ns, "vocab").await;
    let cache = cache("epochbad", &support::valkey(), 1_000);
    cache.ready().await;
    let k1 = support::key(&ns);
    // 1 byte, and 17 bytes: a 16-byte prefix is not a token either.
    for bad in [b"1".to_vec(), vec![7u8; 17]] {
        let _: () = redis::AsyncCommands::set(&mut support::raw().await, &epoch_key, &bad)
            .await
            .expect("SET");

        let (got, token) = cache
            .get_many_at_epoch(&vocab, std::slice::from_ref(&k1), Bound::Timeout)
            .await;
        assert_eq!(got, vec![Lookup::Error], "{} bytes", bad.len());
        assert_eq!(token, None, "{} bytes", bad.len());
        assert_eq!(
            support::raw_get(&epoch_key).await,
            Some(bad.clone()),
            "an unreadable epoch is not overwritten by a read"
        );
    }
}

#[tokio::test]
async fn a_stalled_bump_fails_within_the_bound_and_counts_a_failure() {
    let ns = support::ns("epochbumpfail");
    let (vocab, _) = support::absent_epoch(&ns, "vocab").await;
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = cache("epochbumpfail", &proxy.addr(), 100);
    cache.ready().await;
    let recorded = support::recorded();
    let bumps = "yadgar_epochbumpfail_cache_epoch_bumps_total";
    let failures = "yadgar_epochbumpfail_cache_epoch_bump_failures_total";
    proxy.stall();

    let start = Instant::now();
    let result = cache.bump_epoch(&vocab).await;
    let took = start.elapsed();

    assert!(result.is_err(), "{result:?}");
    assert!(took < Duration::from_millis(300), "took {took:?}");
    assert_eq!(recorded.counter_total(failures), 1);
    assert_eq!(recorded.counter_total(bumps), 0);
}

#[tokio::test]
async fn a_bump_before_the_warm_up_connects_is_a_counted_failure() {
    let ns = support::ns("epochcold");
    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr");
    let cache = cache("epochcold", &closed.to_string(), 100);
    let vocab = Epoch::new("vocab").expect("epoch");
    let recorded = support::recorded();

    assert_eq!(
        cache.bump_epoch(&vocab).await,
        Err(CacheFault::NotConnected)
    );
    assert_eq!(
        recorded.counter_total("yadgar_epochcold_cache_epoch_bump_failures_total"),
        1
    );
    let k1 = support::key(&ns);
    let (got, token) = cache
        .get_many_at_epoch(&vocab, std::slice::from_ref(&k1), Bound::Timeout)
        .await;
    assert_eq!(
        got,
        vec![Lookup::Error],
        "a read fault is an error, never a serve"
    );
    assert_eq!(token, None);
}

#[tokio::test]
async fn a_stalled_epoch_read_is_an_error_with_no_token() {
    let ns = support::ns("epochstall");
    let (vocab, _) = support::absent_epoch(&ns, "vocab").await;
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = cache("epochstall", &proxy.addr(), 100);
    cache.ready().await;
    proxy.stall();
    let keys = support::keys(&ns, 2);

    let (got, token) = cache.get_many_at_epoch(&vocab, &keys, Bound::Timeout).await;
    assert_eq!(got, vec![Lookup::Error; 2]);
    assert_eq!(token, None);
}

#[tokio::test]
async fn a_disabled_cache_skips_epoch_reads_and_bumps() {
    let ns = support::ns("epochoff");
    let cache = Cache::disabled(ns.clone());
    let vocab = Epoch::new("vocab").expect("epoch");
    let keys = support::keys(&ns, 2);
    let (got, token) = cache.get_many_at_epoch(&vocab, &keys, Bound::Timeout).await;
    assert_eq!(got, vec![Lookup::Skipped; 2]);
    assert_eq!(token, None);
    assert_eq!(cache.bump_epoch(&vocab).await, Ok(()));
    let recorded = support::recorded();
    assert_eq!(
        recorded.counter_total("yadgar_epochoff_cache_epoch_bumps_total"),
        0
    );
}

#[tokio::test]
async fn stale_and_the_epoch_ops_are_counted() {
    let ns = support::ns("epochmetrics");
    let (vocab, _) = support::absent_epoch(&ns, "vocab").await;
    let cache = cache("epochmetrics", &support::valkey(), 1_000);
    cache.ready().await;
    let k1 = support::key(&ns);
    let one = std::slice::from_ref(&k1);
    let (_, t) = cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
    cache
        .put_many_at(t.expect("token"), vec![(k1.clone(), b"P".to_vec())])
        .await;
    cache.bump_epoch(&vocab).await.expect("bump");
    cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;

    let recorded = support::recorded();
    let lookups = "yadgar_epochmetrics_cache_lookups_total";
    let calls = "yadgar_epochmetrics_cache_call_seconds";
    assert_eq!(recorded.counter(lookups, "result", "miss"), 1);
    assert_eq!(recorded.counter(lookups, "result", "stale"), 1);
    assert_eq!(
        recorded.samples(calls, "op", "get"),
        2,
        "each MGET is a get"
    );
    assert_eq!(recorded.samples(calls, "op", "epoch"), 1, "the one mint");
    assert_eq!(recorded.samples(calls, "op", "bump"), 1);
    assert_eq!(recorded.samples(calls, "op", "put"), 1);
}

#[tokio::test]
async fn every_bump_makes_the_last_token_stale() {
    let ns = support::ns("epochdouble");
    let (vocab, _) = support::absent_epoch(&ns, "vocab").await;
    let cache = cache("epochdouble", &support::valkey(), 1_000);
    cache.ready().await;
    let k1 = support::key(&ns);
    let one = std::slice::from_ref(&k1);

    let (_, mut t) = cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
    for round in 0..20u8 {
        let read = t.expect("token");
        cache.bump_epoch(&vocab).await.expect("bump");
        let (got, now) = cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
        let now = now.expect("token");
        assert_ne!(now, read, "round {round}: the bump moved the token");
        if round > 0 {
            assert_eq!(
                got,
                vec![Lookup::Stale],
                "round {round}: the last put is stale"
            );
        }
        cache
            .put_many_at(now, vec![(k1.clone(), vec![round])])
            .await;
        assert_eq!(
            cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await.0,
            vec![Lookup::Hit(vec![round])],
            "round {round}"
        );
        t = Some(now);
    }
    cache.bump_epoch(&vocab).await.expect("bump");
    assert_eq!(
        cache.get_many_at_epoch(&vocab, one, Bound::Timeout).await.0,
        vec![Lookup::Stale]
    );
}

#[tokio::test]
async fn a_failed_mint_is_a_miss_counted_as_an_error() {
    let ns = support::ns("epochmintfail");
    let (vocab, _) = support::absent_epoch(&ns, "vocab").await;
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = cache("epochmintfail", &proxy.addr(), 100);
    cache.ready().await;
    let keys = support::keys(&ns, 2);
    proxy.hold("SET");

    let (got, token) = cache.get_many_at_epoch(&vocab, &keys, Bound::Timeout).await;
    proxy.release();

    assert_eq!(got, vec![Lookup::Miss; 2], "the entries are absent");
    assert_eq!(token, None, "no token to write at");
    let recorded = support::recorded();
    let lookups = "yadgar_epochmintfail_cache_lookups_total";
    assert_eq!(recorded.counter(lookups, "result", "error"), 2);
    assert_eq!(recorded.counter(lookups, "result", "miss"), 0);
}
