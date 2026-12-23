//! The client against the test Valkey: batch reads and writes, the TTL on
//! every write, one round trip per read, envelopes, and the dependency tree.

mod support;

use std::time::Duration;

use redis::AsyncCommands;
use support::proxy::Proxy;
use yadgar_cache::{Bound, Cache, Lookup};

fn connected_cache(ns: &str, addr: &str) -> Cache {
    Cache::new(
        support::ns(ns),
        support::settings(1_000, 1_024),
        support::hop(addr),
    )
}

#[tokio::test]
async fn a_written_entry_reads_back_and_carries_the_ttl() {
    let cache = connected_cache("clientput", &support::valkey());
    cache.ready().await;
    let k1 = support::key(&support::ns("clientput"));

    let outcome = cache.put_many(vec![(k1.clone(), b"P".to_vec())]).await;
    assert_eq!(outcome.ok, 1);

    let got = cache
        .get_many(std::slice::from_ref(&k1), Bound::Timeout)
        .await;
    assert_eq!(got, vec![Lookup::Hit(b"P".to_vec())]);

    let pttl: i64 = support::raw().await.pttl(k1.as_str()).await.expect("PTTL");
    // The lower bound pins the unit: PX is milliseconds, so a TTL sent in
    // seconds (300 ms) fails here.
    assert!(
        pttl > 300_000 - 1_000,
        "PTTL {pttl}: every write carries the configured TTL"
    );
    assert!(pttl <= 300_000, "PTTL {pttl} exceeds the configured 300 s");
}

#[tokio::test]
async fn ten_keys_with_four_written_cost_one_mget() {
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = connected_cache("clientbatch", &proxy.addr());
    cache.ready().await;
    let keys = support::keys(&support::ns("clientbatch"), 10);
    let written = [1usize, 3, 4, 8];
    let entries = written
        .iter()
        .map(|&i| (keys[i].clone(), vec![i as u8]))
        .collect();
    cache.put_many(entries).await;

    let before = proxy.commands().len();
    let got = cache.get_many(&keys, Bound::Timeout).await;
    let sent = proxy.commands()[before..].to_vec();

    assert_eq!(
        sent,
        vec!["MGET".to_owned()],
        "one command for the whole call"
    );
    for (i, lookup) in got.iter().enumerate() {
        if written.contains(&i) {
            assert_eq!(*lookup, Lookup::Hit(vec![i as u8]), "key {i}");
        } else {
            assert_eq!(*lookup, Lookup::Miss, "key {i}");
        }
    }
}

#[tokio::test]
async fn an_empty_batch_sends_nothing() {
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = connected_cache("clientempty", &proxy.addr());
    cache.ready().await;
    let before = proxy.commands().len();
    assert!(cache.get_many(&[], Bound::Timeout).await.is_empty());
    assert_eq!(cache.put_many(Vec::new()).await.ok, 0);
    assert_eq!(proxy.commands().len(), before);
}

#[tokio::test]
async fn a_dropped_ticket_still_writes() {
    let cache = connected_cache("clientdrop", &support::valkey());
    cache.ready().await;
    let k1 = support::key(&support::ns("clientdrop"));
    drop(cache.put_many(vec![(k1.clone(), b"kept".to_vec())]));

    let mut got = Lookup::Miss;
    for _ in 0..100 {
        got = cache.get(&k1, Bound::Timeout).await;
        if got != Lookup::Miss {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(got, Lookup::Hit(b"kept".to_vec()));
}

#[tokio::test]
async fn a_value_that_is_not_an_envelope_is_an_error_never_a_hit() {
    let cache = connected_cache("clientbad", &support::valkey());
    cache.ready().await;
    let ns = support::ns("clientbad");
    let (wrong_version, short) = (support::key(&ns), support::key(&ns));
    let mut raw = support::raw().await;
    let _: () = raw
        .set_ex(wrong_version.as_str(), &[0x02u8, 0, b'P'][..], 300)
        .await
        .expect("SET");
    let _: () = raw
        .set_ex(short.as_str(), &[0x01u8, 16, b'P'][..], 300)
        .await
        .expect("SET");

    let got = cache
        .get_many(&[wrong_version, short], Bound::Timeout)
        .await;
    assert_eq!(got, vec![Lookup::Error, Lookup::Error]);
}

#[tokio::test]
async fn a_plain_read_never_serves_an_epoch_entry() {
    let cache = connected_cache("clientepoch", &support::valkey());
    cache.ready().await;
    let k1 = support::key(&support::ns("clientepoch"));
    let value = yadgar_cache::envelope::encode(Some(&[7u8; 16]), b"P");
    let _: () = support::raw()
        .await
        .set_ex(k1.as_str(), value, 300)
        .await
        .expect("SET");

    assert_eq!(cache.get(&k1, Bound::Timeout).await, Lookup::Miss);
}

#[test]
fn the_normal_dependency_tree_holds_no_forbidden_crate() {
    let out = std::process::Command::new(env!("CARGO"))
        .args(["tree", "-e", "normal", "--prefix", "none", "--locked"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("run cargo tree");
    assert!(
        out.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let tree = String::from_utf8(out.stdout).expect("UTF-8 tree");
    for line in tree.lines() {
        let name = line.split_whitespace().next().unwrap_or_default();
        assert!(
            !matches!(name, "tonic" | "sqlx" | "aws-lc-rs" | "aws-lc-sys")
                && !(name.starts_with("yadgar-") && name != "yadgar-cache"),
            "forbidden crate in the normal tree: {line}"
        );
    }
    assert!(
        tree.lines().any(|l| l.starts_with("redis ")),
        "the tree was read"
    );
}
