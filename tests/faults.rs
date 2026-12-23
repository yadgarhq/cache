//! Faults never reach the caller: no dial on a call, a cold cache that
//! connects in the background, the disabled mode, and boot refusals.

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use support::proxy::Proxy;
use yadgar_cache::{Bound, Cache, Lookup};

/// `from_env` reads the process environment; the tests that change it run
/// one at a time.
static ENV: Mutex<()> = Mutex::new(());

const CACHE_VARS: [&str; 4] = [
    "FAULTS_CACHE_ENABLED",
    "FAULTS_CACHE_TTL_SECONDS",
    "FAULTS_CACHE_MAX_ENTRY_BYTES",
    "FAULTS_CACHE_TIMEOUT_MS",
];
const VALKEY_VARS: [&str; 3] = [
    "YADGAR_VALKEY_ADDR",
    "VALKEY_TLS_ENABLED",
    "YADGAR_VALKEY_PASSWORD_FILE",
];

fn set_cache_vars(enabled: &str) {
    for (name, value) in CACHE_VARS.iter().zip([enabled, "300", "1024", "25"]) {
        std::env::set_var(name, value);
    }
}

fn clear_env() {
    for name in CACHE_VARS.iter().chain(VALKEY_VARS.iter()) {
        std::env::remove_var(name);
    }
}

/// A local address nothing listens on.
fn free_addr() -> std::net::SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.local_addr().expect("address")
}

/// A listener that accepts and counts connections and never answers, so a
/// dial against it stays pending (the handshake waits for a reply).
async fn silent_listener() -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("address").to_string();
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&accepted);
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::SeqCst);
            held.push(socket);
        }
    });
    (addr, accepted)
}

#[tokio::test]
async fn a_call_never_dials_while_the_warm_up_is_pending() {
    let (addr, accepted) = silent_listener().await;
    let ns = support::ns("faultsnodial");
    let cache = Cache::new(
        ns.clone(),
        support::settings(50, 1_024),
        support::hop(&addr),
    );
    // The warm-up dials once and waits on the silent handshake.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(accepted.load(Ordering::SeqCst), 1, "the warm-up's one dial");

    let keys = support::keys(&ns, 2);
    for _ in 0..20 {
        let start = Instant::now();
        assert_eq!(
            cache.get_many(&keys, Bound::Timeout).await,
            vec![Lookup::Error; 2]
        );
        assert!(
            start.elapsed() < Duration::from_millis(20),
            "a call waited on a dial"
        );
        let outcome = cache.put_many(vec![(keys[0].clone(), b"P".to_vec())]).await;
        assert_eq!(outcome.error, 1);
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(accepted.load(Ordering::SeqCst), 1, "no call dialled");
}

#[tokio::test]
async fn a_cold_cache_answers_at_once_and_connects_in_the_background() {
    let addr = free_addr();
    let start = Instant::now();
    let cache = Cache::new(
        support::ns("faultscold"),
        support::settings(1_000, 1_024),
        support::hop(&addr.to_string()),
    );
    assert!(start.elapsed() < Duration::from_millis(50), "new did I/O");

    let keys = support::keys(&support::ns("faultscold"), 3);
    let start = Instant::now();
    assert_eq!(
        cache.get_many(&keys, Bound::Timeout).await,
        vec![Lookup::Error; 3]
    );
    assert!(
        start.elapsed() < Duration::from_millis(50),
        "a call waited on a dial"
    );

    // Let the warm-up's first attempt fail against the closed port, so the
    // connect below is its retry, not its first dial.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let proxy = Proxy::start_on(addr, &support::valkey()).await;
    tokio::time::timeout(Duration::from_secs(10), cache.ready())
        .await
        .expect("ready within two retry intervals");
    assert_eq!(
        cache.get_many(&keys, Bound::Timeout).await,
        vec![Lookup::Miss; 3]
    );
    assert_eq!(proxy.accepted(), 1, "one connection, made by the warm-up");
}

#[tokio::test]
async fn a_disabled_cache_skips_everything_and_never_dials() {
    let proxy = Proxy::start(&support::valkey()).await;
    let ns = support::ns("faultsoff");
    let k1 = support::key(&ns);
    let disabled = Cache::disabled(ns.clone());

    let from_env = {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_env();
        set_cache_vars("0");
        std::env::set_var("YADGAR_VALKEY_ADDR", proxy.addr());
        let cache = Cache::from_env(ns, "FAULTS").expect("a disabled cache boots");
        clear_env();
        cache
    };

    for cache in [&disabled, &from_env] {
        assert_eq!(
            cache
                .get_many(std::slice::from_ref(&k1), Bound::Timeout)
                .await,
            vec![Lookup::Skipped]
        );
        let outcome = cache.put_many(vec![(k1.clone(), b"P".to_vec())]).await;
        assert_eq!((outcome.ok, outcome.skipped), (0, 1));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(proxy.accepted(), 0, "a disabled cache has no hop");
}

#[tokio::test]
async fn a_disabled_cache_reads_no_valkey_variable() {
    let cache = {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_env();
        set_cache_vars("0");
        let cache = Cache::from_env(support::ns("faultsnovars"), "FAULTS");
        clear_env();
        cache.expect("no Valkey variable is needed")
    };
    let k1 = support::key(&support::ns("faultsnovars"));
    assert_eq!(cache.get(&k1, Bound::Timeout).await, Lookup::Skipped);
}

#[test]
fn an_enabled_cache_from_env_refuses_a_bad_hop_by_name() {
    let _env = ENV
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    clear_env();
    set_cache_vars("1");
    std::env::set_var("YADGAR_VALKEY_ADDR", "127.0.0.1:6379");
    let missing_switch = Cache::from_env(support::ns("faultsbad"), "FAULTS").err();
    std::env::set_var("VALKEY_TLS_ENABLED", "1");
    std::env::set_var("VALKEY_TLS_CA_FILE", "/nonexistent/ca.pem");
    let tls = Cache::from_env(support::ns("faultsbad"), "FAULTS").err();
    std::env::remove_var("VALKEY_TLS_CA_FILE");
    clear_env();

    assert_eq!(
        missing_switch.expect("refused").variable(),
        "VALKEY_TLS_ENABLED"
    );
    // TLS arrives in C3; until then a TLS hop refuses the boot rather than
    // dialling anything.
    assert_eq!(tls.expect("refused").variable(), "VALKEY_TLS_ENABLED");
}

#[tokio::test]
async fn an_enabled_cache_from_env_connects() {
    let proxy = Proxy::start(&support::valkey()).await;
    let cache = {
        let _env = ENV
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_env();
        set_cache_vars("1");
        std::env::set_var("YADGAR_VALKEY_ADDR", proxy.addr());
        std::env::set_var("VALKEY_TLS_ENABLED", "0");
        let cache = Cache::from_env(support::ns("faultsenv"), "FAULTS");
        clear_env();
        cache.expect("a plaintext hop boots")
    };
    tokio::time::timeout(Duration::from_secs(10), cache.ready())
        .await
        .expect("ready");
    let k1 = support::key(&support::ns("faultsenv"));
    assert_eq!(cache.get(&k1, Bound::Timeout).await, Lookup::Miss);
}

#[tokio::test]
async fn writes_without_a_connection_are_dropped_and_counted() {
    let recorded = support::recorded();
    let cache = Cache::new(
        support::ns("faultsput"),
        support::settings(1_000, 1_024),
        support::hop(&free_addr().to_string()),
    );
    let k1 = support::key(&support::ns("faultsput"));
    let outcome = cache.put_many(vec![(k1, b"P".to_vec())]).await;
    assert_eq!((outcome.ok, outcome.error), (0, 1));
    assert_eq!(
        recorded.counter("yadgar_faultsput_cache_writes_total", "result", "error"),
        1
    );
}
