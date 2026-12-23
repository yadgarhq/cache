//! Epochs across replicas and in races: a bump on one replica is seen by the
//! next read on another, a late write under an old token is stale, and
//! concurrent mints agree on one token (`SET NX GET`).

mod support;

use std::sync::Arc;

use support::proxy::Proxy;

use yadgar_cache::{Bound, Cache, Lookup};

fn replica(ns: &str) -> Cache {
    Cache::new(
        support::ns(ns),
        support::settings(1_000, 1_024),
        support::hop(&support::valkey()),
    )
}

#[tokio::test]
async fn a_bump_on_one_replica_is_seen_by_the_next_read_on_another() {
    let ns = support::ns("racereplica");
    let (vocab, _) = support::absent_epoch(&ns, "vocab").await;
    let a = replica("racereplica");
    let b = replica("racereplica");
    a.ready().await;
    b.ready().await;
    let k1 = support::key(&ns);
    let one = std::slice::from_ref(&k1);
    let (_, t) = a.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
    a.put_many_at(t.expect("token"), vec![(k1.clone(), b"P".to_vec())])
        .await;
    assert_eq!(
        b.get_many_at_epoch(&vocab, one, Bound::Timeout).await.0,
        vec![Lookup::Hit(b"P".to_vec())],
        "both replicas see the cached entry"
    );

    a.bump_epoch(&vocab).await.expect("bump");

    assert_eq!(
        b.get_many_at_epoch(&vocab, one, Bound::Timeout).await.0,
        vec![Lookup::Stale]
    );
}

#[tokio::test]
async fn a_write_under_a_token_read_before_a_bump_is_stale() {
    let ns = support::ns("racelate");
    let (vocab, _) = support::absent_epoch(&ns, "vocab").await;
    let reader = replica("racelate");
    let writer = replica("racelate");
    reader.ready().await;
    writer.ready().await;
    let k1 = support::key(&ns);
    let one = std::slice::from_ref(&k1);

    let (_, t) = reader.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
    let t = t.expect("token");
    writer.bump_epoch(&vocab).await.expect("bump");
    let outcome = reader
        .put_many_at(t, vec![(k1.clone(), b"old".to_vec())])
        .await;
    assert_eq!(outcome.ok, 1, "the late write lands");

    let (got, t2) = reader.get_many_at_epoch(&vocab, one, Bound::Timeout).await;
    assert_eq!(got, vec![Lookup::Stale], "never Hit(old)");
    assert_ne!(t2.expect("token"), t);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sixteen_concurrent_first_reads_agree_on_one_token() {
    let ns = support::ns("racemint");
    let (vocab, epoch_key) = support::absent_epoch(&ns, "vocab").await;
    let replicas: Vec<Arc<Cache>> = (0..4).map(|_| Arc::new(replica("racemint"))).collect();
    for r in &replicas {
        r.ready().await;
    }
    let k1 = support::key(&ns);

    let reads: Vec<_> = (0..16)
        .map(|i| {
            let cache = Arc::clone(&replicas[i % replicas.len()]);
            let vocab = vocab.clone();
            let k1 = k1.clone();
            tokio::spawn(async move {
                cache
                    .get_many_at_epoch(&vocab, std::slice::from_ref(&k1), Bound::Timeout)
                    .await
            })
        })
        .collect();
    let mut tokens = Vec::new();
    for read in reads {
        let (got, token) = read.await.expect("read task");
        assert_eq!(got, vec![Lookup::Miss]);
        tokens.push(token.expect("every read returns a token"));
    }

    let first = tokens[0];
    assert!(tokens.iter().all(|t| *t == first), "one token for all 16");
    let stored = support::raw_get(&epoch_key).await.expect("epoch key");
    assert_eq!(stored.as_slice(), first.as_bytes().as_slice());
}

#[tokio::test]
async fn a_mint_that_races_a_bump_adopts_the_bumped_token() {
    let ns = support::ns("racemintbump");
    let (vocab, epoch_key) = support::absent_epoch(&ns, "vocab").await;
    let proxy = Proxy::start(&support::valkey()).await;
    let reader = Arc::new(Cache::new(
        ns.clone(),
        support::settings(1_000, 1_024),
        support::hop(&proxy.addr()),
    ));
    let bumper = replica("racemintbump");
    reader.ready().await;
    bumper.ready().await;
    let k1 = support::key(&ns);

    // The reader's MGET sees no epoch; its SET NX GET is held at the proxy.
    proxy.hold("SET");
    let read = {
        let reader = Arc::clone(&reader);
        let vocab = vocab.clone();
        let k1 = k1.clone();
        tokio::spawn(async move {
            reader
                .get_many_at_epoch(&vocab, std::slice::from_ref(&k1), Bound::Timeout)
                .await
        })
    };
    proxy.wait_held(1).await;
    bumper.bump_epoch(&vocab).await.expect("bump");
    let bumped = support::raw_get(&epoch_key).await.expect("epoch key");
    proxy.release();

    let (got, token) = read.await.expect("read task");
    assert_eq!(got, vec![Lookup::Miss]);
    assert_eq!(
        token.expect("token").as_bytes().as_slice(),
        bumped.as_slice(),
        "the reader adopts the bump's token"
    );
    assert_eq!(
        support::raw_get(&epoch_key).await,
        Some(bumped),
        "the held mint did not overwrite the bump"
    );
}
