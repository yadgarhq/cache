//! The client: batch reads and writes over the shared Valkey, each bounded
//! in time, none ever an error to the caller.
//!
//! The consumer treats every [`Lookup`] other than `Hit` the same way
//! (compute, or read the source); the variants exist for the metrics and for
//! tests. A write is spawned and never awaited by the caller (llm plan: "not
//! awaited past the answer").

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::task::{AbortHandle, JoinHandle};

use crate::config::{CacheSettings, ConfigError, ValkeyConfig};
use crate::connection::{self, classify, CacheFault, Shared};
use crate::envelope;
use crate::epoch::{self, Epoch, EpochToken};
use crate::key::{Key, Namespace};
use crate::metrics::{LookupResult, Metrics, Op, WriteResult};

/// How long a call may take, from the caller's side. The library uses
/// `min(settings.timeout, bound)`. A bound with no time left skips the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bound {
    /// The configured `<P>_CACHE_TIMEOUT_MS`.
    Timeout,
    /// No later than this instant, and never past the configured timeout.
    Until(Instant),
}

/// The answer for one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lookup {
    Hit(Vec<u8>),
    Miss,
    /// An entry whose epoch is not current (epoch reads only).
    Stale,
    /// A fault, or a stored value that is not a valid envelope.
    Error,
    /// The cache is disabled, or the bound left no time.
    Skipped,
}

/// What a write did, per entry. Never an error to the caller: a fault is
/// counted and dropped.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteOutcome {
    pub ok: usize,
    /// Payloads over `<P>_CACHE_MAX_ENTRY_BYTES`, not written.
    pub too_large: usize,
    pub error: usize,
    /// The cache is disabled.
    pub skipped: usize,
}

/// A write in flight. Dropping it leaves the write running (best effort);
/// awaiting it returns the write's outcome.
#[derive(Debug)]
pub struct WriteTicket {
    outcome: WriteOutcome,
    task: Option<(JoinHandle<WriteOutcome>, usize)>,
}

impl IntoFuture for WriteTicket {
    type Output = WriteOutcome;
    type IntoFuture = Pin<Box<dyn Future<Output = WriteOutcome> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let mut outcome = self.outcome;
            if let Some((task, sent)) = self.task {
                let done = task.await.unwrap_or(WriteOutcome {
                    error: sent,
                    ..WriteOutcome::default()
                });
                outcome.ok += done.ok;
                outcome.error += done.error;
            }
            outcome
        })
    }
}

#[derive(Debug)]
enum Mode {
    Disabled(Metrics),
    Enabled {
        settings: CacheSettings,
        shared: Arc<Shared>,
        warm: AbortHandle,
    },
}

/// One consumer's cache.
#[derive(Debug)]
pub struct Cache {
    mode: Mode,
}

/// Installs `ring` as the process's `rustls` provider unless one is already
/// installed, which then stands (an `Err` here). `rustls` picks a default
/// from its crate features only when exactly one provider feature is on: a
/// consumer whose tree also enables `aws-lc-rs` on `rustls` would otherwise
/// panic at the first TLS dial. Idempotent, and it cannot panic.
fn install_crypto_provider() {
    // `default_provider` is deprecated from rustls 0.23.48 for lacking
    // post-quantum key exchange. `ring` is the estate's provider (D63), and
    // the alternative here is a panic, not a better provider.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

impl Drop for Cache {
    fn drop(&mut self) {
        if let Mode::Enabled { warm, .. } = &self.mode {
            warm.abort();
        }
    }
}

impl Cache {
    /// No I/O. Spawns the background warm-up, so it needs a Tokio runtime.
    /// Settings with the cache disabled give [`Cache::disabled`].
    pub fn new(ns: Namespace, settings: CacheSettings, valkey: ValkeyConfig) -> Self {
        if !settings.enabled() {
            return Self::disabled(ns);
        }
        if valkey.tls().is_some() {
            install_crypto_provider();
        }
        let shared = Arc::new(Shared::new(ns.as_str(), &valkey, settings.timeout()));
        let warm = tokio::spawn(connection::warm(Arc::downgrade(&shared))).abort_handle();
        Self {
            mode: Mode::Enabled {
                settings,
                shared,
                warm,
            },
        }
    }

    /// Every lookup is `Skipped` and every write a no-op. Reads no Valkey
    /// variable, spawns nothing and never dials.
    pub fn disabled(ns: Namespace) -> Self {
        Self {
            mode: Mode::Disabled(Metrics::new(ns.as_str())),
        }
    }

    /// Built from the environment: [`Cache::disabled`] when
    /// `<prefix>_CACHE_ENABLED` is `"0"`, [`Cache::new`] otherwise. A
    /// configuration mistake refuses the boot, naming the variable.
    pub fn from_env(ns: Namespace, prefix: &str) -> Result<Self, ConfigError> {
        Self::from_lookup(ns, prefix, &|name| std::env::var(name).ok())
    }

    /// [`Cache::from_env`] over any lookup.
    pub fn from_lookup(
        ns: Namespace,
        prefix: &str,
        lookup: &impl Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let settings = CacheSettings::from_lookup(prefix, lookup)?;
        if !settings.enabled() {
            return Ok(Self::disabled(ns));
        }
        let valkey = ValkeyConfig::from_lookup(lookup)?;
        Ok(Self::new(ns, settings, valkey))
    }

    /// Resolves once the warm-up has connected. Never resolves for a
    /// disabled cache. For tests and readiness logs; gate nothing on it.
    pub async fn ready(&self) {
        match &self.mode {
            Mode::Disabled(_) => std::future::pending().await,
            Mode::Enabled { shared, .. } => shared.ready().await,
        }
    }

    /// One `MGET` for all keys, bounded by `min(settings.timeout, bound)`.
    /// Answers in key order. Never dials.
    pub async fn get_many(&self, keys: &[Key], bound: Bound) -> Vec<Lookup> {
        if keys.is_empty() {
            return Vec::new();
        }
        let (settings, shared) = match &self.mode {
            Mode::Disabled(metrics) => return skipped(metrics, keys.len()),
            Mode::Enabled {
                settings, shared, ..
            } => (settings, shared),
        };
        let Some(limit) = limit(settings.timeout(), bound) else {
            return skipped(&shared.metrics, keys.len());
        };
        let names: Vec<&str> = keys.iter().map(Key::as_str).collect();
        let answers = match mget(shared, &names, limit).await {
            Ok(values) => values.iter().map(|v| decode(v.as_deref())).collect(),
            Err(fault) => {
                shared.fault("get", fault);
                vec![Lookup::Error; keys.len()]
            }
        };
        count(&shared.metrics, &answers);
        answers
    }

    /// [`Cache::get_many`] for one key.
    pub async fn get(&self, key: &Key, bound: Bound) -> Lookup {
        let mut answers = self.get_many(std::slice::from_ref(key), bound).await;
        answers.pop().unwrap_or(Lookup::Error)
    }

    /// Writes every entry with `SET <key> <envelope> PX <ttl>`, pipelined in
    /// one round trip on a spawned task bounded by `settings.timeout`. A
    /// payload over `max_entry_bytes` is not written (the cap is on the
    /// payload, not the envelope). Needs a Tokio runtime.
    pub fn put_many(&self, entries: Vec<(Key, Vec<u8>)>) -> WriteTicket {
        self.put_entries(None, entries)
    }

    /// [`Cache::put_many`] for one entry.
    pub fn put(&self, key: Key, payload: Vec<u8>) -> WriteTicket {
        self.put_many(vec![(key, payload)])
    }

    /// One `MGET` of the epoch key and every key, so the epoch and the
    /// entries are read at one instant, bounded by
    /// `min(settings.timeout, bound)`. An entry is a `Hit` only when it was
    /// written at the epoch's current token, and `Stale` when written at
    /// another; a plain entry is a `Miss`. Returns the token read: pass it
    /// to [`Cache::put_many_at`] for anything fetched from the source after
    /// this call.
    ///
    /// An absent epoch (never created, evicted, or lost in a restart) makes
    /// every key a `Miss` and is minted with `SET <epoch key> <fresh token>
    /// NX GET` inside the same bound; racing minters all return the token
    /// that won. An epoch that cannot be confirmed (a fault, or a stored
    /// value that is not a token) makes every key an `Error` and returns no
    /// token: an entry is never served on an unconfirmed epoch. An absent
    /// epoch whose mint fails leaves every key `Miss` (the entries are
    /// absent) with no token, and counts them `error`.
    pub async fn get_many_at_epoch(
        &self,
        epoch: &Epoch,
        keys: &[Key],
        bound: Bound,
    ) -> (Vec<Lookup>, Option<EpochToken>) {
        let (settings, shared) = match &self.mode {
            Mode::Disabled(metrics) => return (skipped(metrics, keys.len()), None),
            Mode::Enabled {
                settings, shared, ..
            } => (settings, shared),
        };
        let Some(limit) = limit(settings.timeout(), bound) else {
            return (skipped(&shared.metrics, keys.len()), None);
        };
        let deadline = Instant::now() + limit;
        let epoch_key = epoch.key(shared.ns());
        let mut names = Vec::with_capacity(keys.len() + 1);
        names.push(epoch_key.as_str());
        names.extend(keys.iter().map(Key::as_str));
        let read = match mget(shared, &names, limit).await {
            Ok(values) => epoch::answers(shared, &epoch_key, values, deadline).await,
            Err(fault) => {
                shared.fault("get", fault);
                epoch::EpochRead {
                    answers: vec![Lookup::Error; keys.len()],
                    token: None,
                    count_as_error: false,
                }
            }
        };
        if read.count_as_error {
            shared
                .metrics
                .lookups(LookupResult::Error, read.answers.len());
        } else {
            count(&shared.metrics, &read.answers);
        }
        (read.answers, read.token)
    }

    /// [`Cache::put_many`] at an epoch: each entry stores `token`, which must
    /// come from a read ([`Cache::get_many_at_epoch`]) made before the source
    /// was read. If the epoch was bumped since, the entries land and the next
    /// read sees them as `Stale`; nothing is ever served under a token the
    /// epoch no longer holds.
    pub fn put_many_at(&self, token: EpochToken, entries: Vec<(Key, Vec<u8>)>) -> WriteTicket {
        self.put_entries(Some(token.as_bytes()), entries)
    }

    /// Moves the epoch to a fresh random token with `SET <epoch key>
    /// <token>` (no TTL), awaited and bounded by `settings.timeout`. Every
    /// entry written at an earlier token reads `Stale` from then on, on every
    /// replica. `Err` is for counting only: the consumer answers its caller
    /// anyway (tag S10). A disabled cache does nothing and answers `Ok`.
    pub async fn bump_epoch(&self, epoch: &Epoch) -> Result<(), CacheFault> {
        let (settings, shared) = match &self.mode {
            Mode::Disabled(_) => return Ok(()),
            Mode::Enabled {
                settings, shared, ..
            } => (settings, shared),
        };
        let result = epoch::bump(shared, &epoch.key(shared.ns()), settings.timeout()).await;
        shared.metrics.bump(result.is_ok());
        match result {
            Ok(()) => shared.reached(),
            Err(fault) => shared.fault("bump", fault),
        }
        result
    }

    /// The writes of [`Cache::put_many`] and [`Cache::put_many_at`].
    fn put_entries(
        &self,
        epoch: Option<&[u8; envelope::TOKEN_LEN]>,
        entries: Vec<(Key, Vec<u8>)>,
    ) -> WriteTicket {
        let (settings, shared) = match &self.mode {
            Mode::Disabled(metrics) => {
                metrics.writes(WriteResult::Skipped, entries.len());
                return WriteTicket {
                    outcome: WriteOutcome {
                        skipped: entries.len(),
                        ..WriteOutcome::default()
                    },
                    task: None,
                };
            }
            Mode::Enabled {
                settings, shared, ..
            } => (settings, shared),
        };
        let total = entries.len();
        let fitting: Vec<(Key, Vec<u8>)> = entries
            .into_iter()
            .filter(|(_, payload)| payload.len() <= settings.max_entry_bytes())
            .map(|(key, payload)| (key, envelope::encode(epoch, &payload)))
            .collect();
        let outcome = WriteOutcome {
            too_large: total - fitting.len(),
            ..WriteOutcome::default()
        };
        shared
            .metrics
            .writes(WriteResult::TooLarge, outcome.too_large);
        if fitting.is_empty() {
            return WriteTicket {
                outcome,
                task: None,
            };
        }
        let sent = fitting.len();
        let task = tokio::spawn(write(
            Arc::clone(shared),
            fitting,
            settings.ttl(),
            settings.timeout(),
        ));
        WriteTicket {
            outcome,
            task: Some((task, sent)),
        }
    }
}

/// `min(timeout, bound)`, or `None` when the bound leaves no time.
fn limit(timeout: Duration, bound: Bound) -> Option<Duration> {
    let limit = match bound {
        Bound::Timeout => timeout,
        Bound::Until(at) => at.saturating_duration_since(Instant::now()).min(timeout),
    };
    (!limit.is_zero()).then_some(limit)
}

fn skipped(metrics: &Metrics, n: usize) -> Vec<Lookup> {
    metrics.lookups(LookupResult::Skipped, n);
    vec![Lookup::Skipped; n]
}

/// A plain read serves only plain entries: an entry carrying an epoch token
/// is a `Miss` here, and a value that does not decode is an `Error`.
fn decode(value: Option<&[u8]>) -> Lookup {
    let Some(value) = value else {
        return Lookup::Miss;
    };
    match envelope::decode(value) {
        Ok(envelope::Decoded {
            epoch: None,
            payload,
        }) => Lookup::Hit(payload.to_vec()),
        Ok(_) => Lookup::Miss,
        Err(_) => Lookup::Error,
    }
}

fn count(metrics: &Metrics, answers: &[Lookup]) {
    let (mut hit, mut miss, mut stale, mut error) = (0, 0, 0, 0);
    for answer in answers {
        match answer {
            Lookup::Hit(_) => hit += 1,
            Lookup::Stale => stale += 1,
            Lookup::Error => error += 1,
            Lookup::Miss | Lookup::Skipped => miss += 1,
        }
    }
    metrics.lookups(LookupResult::Hit, hit);
    metrics.lookups(LookupResult::Miss, miss);
    metrics.lookups(LookupResult::Stale, stale);
    metrics.lookups(LookupResult::Error, error);
}

pub(crate) type Values = Vec<Option<Vec<u8>>>;

/// One `MGET`, inside an outer timeout of `limit`.
async fn mget(shared: &Shared, keys: &[&str], limit: Duration) -> Result<Values, CacheFault> {
    let mut conn = shared.conn().ok_or(CacheFault::NotConnected)?;
    let mut cmd = redis::cmd("MGET");
    for key in keys {
        cmd.arg(*key);
    }
    let start = Instant::now();
    let reply = tokio::time::timeout(limit, cmd.query_async::<Values>(&mut conn)).await;
    shared.metrics.call(Op::Get, start.elapsed());
    match reply {
        Ok(Ok(values)) if values.len() == keys.len() => {
            shared.reached();
            Ok(values)
        }
        Ok(Ok(_)) => Err(CacheFault::Reply),
        Ok(Err(e)) => Err(classify(&e)),
        Err(_) => Err(CacheFault::Timeout),
    }
}

/// The spawned half of [`Cache::put_many`].
async fn write(
    shared: Arc<Shared>,
    entries: Vec<(Key, Vec<u8>)>,
    ttl: Duration,
    limit: Duration,
) -> WriteOutcome {
    let n = entries.len();
    let result = match shared.conn() {
        None => Err(CacheFault::NotConnected),
        Some(mut conn) => {
            let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
            let mut pipe = redis::pipe();
            for (key, value) in &entries {
                pipe.cmd("SET")
                    .arg(key.as_str())
                    .arg(value.as_slice())
                    .arg("PX")
                    .arg(ttl_ms)
                    .ignore();
            }
            let start = Instant::now();
            let reply = tokio::time::timeout(limit, pipe.query_async::<()>(&mut conn)).await;
            shared.metrics.call(Op::Put, start.elapsed());
            match reply {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(classify(&e)),
                Err(_) => Err(CacheFault::Timeout),
            }
        }
    };
    match result {
        Ok(()) => {
            shared.reached();
            shared.metrics.writes(WriteResult::Ok, n);
            WriteOutcome {
                ok: n,
                ..WriteOutcome::default()
            }
        }
        Err(fault) => {
            shared.fault("put", fault);
            shared.metrics.writes(WriteResult::Error, n);
            WriteOutcome {
                error: n,
                ..WriteOutcome::default()
            }
        }
    }
}
