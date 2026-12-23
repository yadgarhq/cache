//! Shared test helpers. Each `tests/*.rs` file is its own binary and pulls in
//! what it uses, so some helpers are unused in some binaries.
#![allow(dead_code)]

pub mod capture;
pub mod proxy;
pub mod tls;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use yadgar_cache::{CacheSettings, Key, KeyBuilder, Kind, Namespace, ValkeyConfig};

/// The test Valkey, `host:port`. Unset is a failure, never a skip: a cache
/// test that cannot reach a server has measured nothing.
pub fn valkey() -> String {
    let Ok(addr) = std::env::var("YADGAR_TEST_VALKEY") else {
        panic!("YADGAR_TEST_VALKEY is not set: these tests need a plaintext Valkey (host:port)");
    };
    addr
}

/// Bytes no earlier run wrote: the clock, the process and a counter. Key
/// parts use them, so a rerun against the same server never finds the last
/// run's entries.
pub fn fresh() -> Vec<u8> {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after 1970")
        .as_nanos();
    let mut bytes = nanos.to_be_bytes().to_vec();
    bytes.extend_from_slice(&std::process::id().to_be_bytes());
    bytes.extend_from_slice(&COUNTER.fetch_add(1, Ordering::SeqCst).to_be_bytes());
    bytes
}

pub fn ns(name: &str) -> Namespace {
    Namespace::new(name).expect("test namespace")
}

/// A key no earlier run wrote.
pub fn key(ns: &Namespace) -> Key {
    let kind = Kind::new("test").expect("test kind");
    KeyBuilder::new(ns, &kind).part(&fresh()).finish()
}

pub fn keys(ns: &Namespace, n: usize) -> Vec<Key> {
    (0..n).map(|_| key(ns)).collect()
}

/// Settings through the real parse: TTL 300 s.
pub fn settings(timeout_ms: u64, max_entry_bytes: u64) -> CacheSettings {
    let vars: HashMap<String, String> = [
        ("T_CACHE_ENABLED", "1".to_owned()),
        ("T_CACHE_TTL_SECONDS", "300".to_owned()),
        ("T_CACHE_MAX_ENTRY_BYTES", max_entry_bytes.to_string()),
        ("T_CACHE_TIMEOUT_MS", timeout_ms.to_string()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v))
    .collect();
    CacheSettings::from_lookup("T", &|name| vars.get(name).cloned()).expect("test settings")
}

/// A plaintext hop to `addr` with no password, through the real parse.
pub fn hop(addr: &str) -> ValkeyConfig {
    let addr = addr.to_owned();
    ValkeyConfig::from_lookup(&|name| match name {
        "YADGAR_VALKEY_ADDR" => Some(addr.clone()),
        "VALKEY_TLS_ENABLED" => Some("0".to_owned()),
        _ => None,
    })
    .expect("test hop")
}

/// A direct connection to the test Valkey, for checks behind the library's
/// back (PTTL, raw values).
pub async fn raw() -> redis::aio::MultiplexedConnection {
    redis::Client::open(format!("redis://{}", valkey()))
        .expect("client")
        .get_multiplexed_async_connection()
        .await
        .expect("connect to the test Valkey")
}

/// The process's metrics. The debugging recorder's snapshot resets what it
/// reads, so every snapshot is folded into one running total and tests
/// assert on that, by name: each test uses its own namespace.
type Totals = HashMap<(String, Vec<(String, String)>), (u64, usize)>;

pub struct Recorded {
    snapshotter: Snapshotter,
    totals: Mutex<Totals>,
    /// The value each unlabelled gauge held at the latest snapshot that
    /// carried it. The recorder zeroes a gauge it reads, so read a gauge
    /// right after the event under test, with no other test snapshotting.
    gauges: Mutex<HashMap<String, f64>>,
}

pub fn recorded() -> &'static Recorded {
    static RECORDED: OnceLock<Recorded> = OnceLock::new();
    RECORDED.get_or_init(|| {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        recorder
            .install()
            .expect("one global recorder per test binary");
        Recorded {
            snapshotter,
            totals: Mutex::new(HashMap::new()),
            gauges: Mutex::new(HashMap::new()),
        }
    })
}

impl Recorded {
    fn fold(&self) -> std::sync::MutexGuard<'_, Totals> {
        let mut totals = self.totals.lock().unwrap_or_else(PoisonError::into_inner);
        let mut gauges = self.gauges.lock().unwrap_or_else(PoisonError::into_inner);
        for (key, _, _, value) in self.snapshotter.snapshot().into_vec() {
            let key = key.key();
            let mut labels: Vec<(String, String)> = key
                .labels()
                .map(|l| (l.key().to_owned(), l.value().to_owned()))
                .collect();
            labels.sort();
            let name = key.name().to_owned();
            let entry = totals.entry((name.clone(), labels)).or_default();
            match value {
                DebugValue::Counter(n) => entry.0 += n,
                DebugValue::Histogram(samples) => entry.1 += samples.len(),
                DebugValue::Gauge(v) => {
                    gauges.insert(name.clone(), v.into_inner());
                }
            }
        }
        totals
    }

    /// An unlabelled gauge's value, or `None` when it was never set.
    pub fn gauge(&self, name: &str) -> Option<f64> {
        drop(self.fold());
        self.gauges
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .copied()
    }

    /// The running total of a counter with one label.
    pub fn counter(&self, name: &str, label: &str, value: &str) -> u64 {
        let labels = vec![(label.to_owned(), value.to_owned())];
        self.fold()
            .get(&(name.to_owned(), labels))
            .map_or(0, |e| e.0)
    }

    /// The running total of a counter, summed over every label set.
    pub fn counter_total(&self, name: &str) -> u64 {
        self.fold()
            .iter()
            .filter(|((n, _), _)| n == name)
            .map(|(_, e)| e.0)
            .sum()
    }

    /// The number of samples a histogram with one label has taken.
    pub fn samples(&self, name: &str, label: &str, value: &str) -> usize {
        let labels = vec![(label.to_owned(), value.to_owned())];
        self.fold()
            .get(&(name.to_owned(), labels))
            .map_or(0, |e| e.1)
    }
}

/// An epoch of `name` in a fresh state: its key, `yc1:<ns>:epoch:<name>`, is
/// deleted, because an epoch key carries no TTL and would outlive a run.
pub async fn absent_epoch(ns: &Namespace, name: &str) -> (yadgar_cache::Epoch, String) {
    let epoch = yadgar_cache::Epoch::new(name).expect("test epoch");
    let key = format!("yc1:{}:epoch:{name}", ns.as_str());
    let _: () = redis::AsyncCommands::del(&mut raw().await, &key)
        .await
        .expect("DEL the epoch key");
    (epoch, key)
}

/// The raw bytes a key holds, or `None`.
pub async fn raw_get(key: &str) -> Option<Vec<u8>> {
    redis::AsyncCommands::get(&mut raw().await, key)
        .await
        .expect("GET")
}
