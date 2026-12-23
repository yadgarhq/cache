//! The Valkey hop: the client, the lazily populated connection, the
//! background warm-up, the fault classes and the warning cadence.
//!
//! A call never dials. Only the warm-up task does, so a cold or absent Valkey
//! costs a caller nothing but misses, and boot never waits on it (D68). That
//! holds after the first connect too (yaadgaar 1119): the connection is a
//! plain `MultiplexedConnection` in a slot, never redis's `ConnectionManager`,
//! which redials inline from the call that saw the loss. A call that sees the
//! connection lost empties the slot and answers at once; the warm-up, which
//! runs for the life of the `Cache`, makes the next one at its cadence.

use std::sync::{Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use redis::aio::MultiplexedConnection;
use redis::{AsyncConnectionConfig, IntoConnectionInfo};
use tokio::sync::watch;
use tokio::time::error::Elapsed;

use crate::config::ValkeyConfig;
use crate::metrics::Metrics;

/// How long one connect attempt may take, as gateway's.
const CONNECT_BUDGET: Duration = Duration::from_secs(15); // ADR-0569-EXCEPTION(CC): gateway's connect attempt budget; bounds the warm-up task, never a caller.

/// The warm-up's wait after a failed attempt, as gateway's
/// `src/limit/valkey/warm.rs` (ADR-0893's outage redial).
const RETRY: Duration = Duration::from_secs(5); // ADR-0569-EXCEPTION(CC): ADR-0893's outage redial interval; bounds no caller.

/// The warm-up's wait after Valkey refused the credential: a refusal ends
/// when somebody fixes a Secret, not when the network heals (ADR-0893).
const REFUSED_RETRY: Duration = Duration::from_secs(60); // ADR-0569-EXCEPTION(CC): ADR-0893's refused-credential redial interval; bounds no caller.

/// Consecutive response timeouts on one connection that mark it down, so
/// the warm-up redials it (yaadgaar 1119, N2). A peer lost without a reset
/// (half-open) answers nothing and closes nothing, and redis reports a
/// response timeout as recoverable, so without this count every call would
/// pay the response timeout until kernel TCP gives up (about 15 min). Three,
/// not one: a single slow reply on a healthy node must not cost a redial.
/// Only redis's own response timeout (two thirds of the cache timeout)
/// counts, never the outer bound: a short caller bound can expire on a
/// healthy connection. So a caller whose bound is shorter than two thirds of
/// the timeout never counts a stall. Calls are counted, not pauses: three
/// calls in flight through one server pause count three. Any reply on the
/// same connection resets the count, error replies included (`WRONGTYPE`,
/// `OOM`, `NOAUTH`, `BUSY`, `MISCONF`, which redis rates `Extension`, and a
/// reply this library could not convert, which redis rates `Parse`).
const STALL_LIMIT: u32 = 3; // ADR-0569-EXCEPTION(CC): a count of the library's own response timeouts, bounds no caller.

/// At most one fault warning per `Cache` in this interval (K3, E3, L5).
const WARN_INTERVAL: Duration = Duration::from_secs(60); // ADR-0569-EXCEPTION(CC): the warning cadence K3, E3 and L5 rule; bounds no caller.

/// Why a call did not reach an answer. Never an error to the caller's
/// caller: reads turn it into [`crate::Lookup::Error`], writes count and drop
/// it. Its text names the class only, never a key, a part or a payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CacheFault {
    /// The warm-up has not connected yet; the call did not dial.
    #[error("not connected")]
    NotConnected,
    /// The call outlived its bound.
    #[error("timeout")]
    Timeout,
    /// Valkey refused the connection.
    #[error("refused")]
    Refused,
    /// Valkey refused the credential (`WRONGPASS`, `NOAUTH`, `NOPERM`).
    #[error("authentication")]
    Authentication,
    /// The connection dropped or failed with an I/O error.
    #[error("i/o")]
    Io,
    /// Valkey answered with an error or a reply of the wrong shape.
    #[error("reply")]
    Reply,
    /// The TLS handshake failed: the server's certificate did not verify
    /// against the CA bundle, or the server refused the client leaf. Never a
    /// reason to dial in cleartext.
    #[error("tls")]
    Tls,
    /// The operating system's random source failed, so no epoch token could
    /// be made. Nothing was sent.
    #[error("random source")]
    Random,
}

/// The estate Valkey's fixed TLS listener (B-V2, ADR-0852), as gateway's
/// `src/limit/valkey.rs`. With TLS on, the port of `YADGAR_VALKEY_ADDR` is
/// the plaintext one and is never dialled.
const TLS_PORT: u16 = 6380; // ADR-0569-EXCEPTION(CC): the estate Valkey's fixed TLS port (B-V2), part of the hop contract, not a tuning knob.

/// Sorts a `redis` error into a fault class. Authentication first: a wrong
/// password fails the handshake, which `redis` also reports as a failed
/// connection (gateway `src/limit/script.rs`, `classify`). TLS before I/O:
/// `tokio-rustls` reports a handshake failure as an `io::Error` wrapping a
/// `rustls::Error`. `InvalidClientConfig` is TLS too: `redis` reports a leaf
/// `rustls` will not take that way, when the client config is built.
pub(crate) fn classify(e: &redis::RedisError) -> CacheFault {
    if e.kind() == redis::ErrorKind::AuthenticationFailed
        || matches!(e.code(), Some("NOAUTH" | "WRONGPASS" | "NOPERM"))
    {
        CacheFault::Authentication
    } else if e.kind() == redis::ErrorKind::InvalidClientConfig
        || std::error::Error::source(e).is_some_and(holds_tls_error)
    {
        CacheFault::Tls
    } else if e.is_connection_refusal() {
        CacheFault::Refused
    } else if e.is_timeout() {
        CacheFault::Timeout
    } else if e.is_connection_dropped() || e.is_io_error() {
        CacheFault::Io
    } else {
        CacheFault::Reply
    }
}

/// Whether `err` or anything in its source chain is a `rustls::Error`.
/// `redis` keeps its inner error as an `Arc<dyn Error>`, and an `io::Error`
/// carries its payload in `get_ref`, outside the source chain; both are
/// opened here.
fn holds_tls_error(err: &(dyn std::error::Error + 'static)) -> bool {
    type Shared = std::sync::Arc<dyn std::error::Error + Send + Sync>;
    if err.is::<rustls::Error>() {
        return true;
    }
    if let Some(inner) = err.downcast_ref::<Shared>() {
        let inner: &(dyn std::error::Error + 'static) = &**inner;
        return holds_tls_error(inner);
    }
    if let Some(inner) = err
        .downcast_ref::<std::io::Error>()
        .and_then(std::io::Error::get_ref)
    {
        let inner: &(dyn std::error::Error + 'static) = inner;
        if holds_tls_error(inner) {
            return true;
        }
    }
    err.source().is_some_and(holds_tls_error)
}

/// The warm-up's wait after a failed attempt.
fn retry_after(fault: CacheFault) -> Duration {
    if fault == CacheFault::Authentication {
        REFUSED_RETRY
    } else {
        RETRY
    }
}

/// What a call's error says about its connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seen {
    /// Valkey answered.
    Reply,
    /// No answer within the response timeout.
    Stall,
    /// The connection is gone.
    Lost,
}

/// Sorts a call's error: a response timeout is a stall, any other I/O error
/// (the connection dropped or reset) a loss, and everything else a reply.
/// Valkey's error replies are `Server` or `Extension` (`WRONGTYPE`, `OOM`,
/// `NOAUTH`, `BUSY`, `MISCONF`, every pipeline error) in redis 1.8, and a
/// reply this library could not convert is `Parse`, which redis rates
/// unrecoverable: the server answered all of them, so none marks the
/// connection down.
fn judge(e: &redis::RedisError) -> Seen {
    if e.is_timeout() {
        Seen::Stall
    } else if e.is_io_error() || e.is_connection_dropped() {
        Seen::Lost
    } else {
        Seen::Reply
    }
}

/// The connection slot. Only the warm-up fills it; a call that sees the
/// connection lost empties it. `generation` numbers each connection the
/// warm-up makes, so a late outcome of an earlier connection never touches
/// the current one.
#[derive(Debug, Default)]
struct Slot {
    generation: u64,
    conn: Option<MultiplexedConnection>,
    /// Consecutive response timeouts on the current connection.
    stalls: u32,
}

/// A connection taken from the slot, for one call. Hand its outcome back
/// with [`Shared::outcome`].
pub(crate) struct Link {
    generation: u64,
    pub(crate) conn: MultiplexedConnection,
}

/// The state one `Cache` shares with its warm-up and its write tasks.
#[derive(Debug)]
pub(crate) struct Shared {
    ns: String,
    pub(crate) metrics: Metrics,
    client: Result<redis::Client, CacheFault>,
    slot: Mutex<Slot>,
    /// `true` while the slot holds a connection that has not yet failed a
    /// call. A connection that dies with no call on it stays here until the
    /// next call sees the loss.
    ready: watch::Sender<bool>,
    response_timeout: Duration,
    last_warning: Mutex<Option<Instant>>,
}

impl Shared {
    /// Builds the client. No I/O: the password is recorded for the handshake
    /// with `set_password`, never spliced into a URL (gateway's reasoning: a
    /// URL truncates at '@', '/' or '#').
    pub(crate) fn new(ns: &str, valkey: &ValkeyConfig, timeout: Duration) -> Self {
        Self {
            ns: ns.to_owned(),
            metrics: Metrics::new(ns),
            client: client(valkey),
            slot: Mutex::new(Slot::default()),
            ready: watch::Sender::new(false),
            // Two thirds of the caller's budget, so a command fault comes back
            // as its own class and the outer timeout reports only a real stall
            // (gateway's `connect_config`, ledger 1430).
            response_timeout: timeout.mul_f64(2.0 / 3.0), // ADR-0569-EXCEPTION(CC): a fraction of the caller's own budget, not a tuning knob.
            last_warning: Mutex::new(None),
        }
    }

    /// The namespace this state belongs to.
    pub(crate) fn ns(&self) -> &str {
        &self.ns
    }

    fn slot(&self) -> std::sync::MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The connection, while the warm-up's latest one is held. Never dials:
    /// `None` is [`CacheFault::NotConnected`].
    pub(crate) fn link(&self) -> Result<Link, CacheFault> {
        let slot = self.slot();
        slot.conn
            .clone()
            .map(|conn| Link {
                generation: slot.generation,
                conn,
            })
            .ok_or(CacheFault::NotConnected)
    }

    /// Resolves while a connection is held that has not yet failed a call:
    /// at once when it is, else when the warm-up next connects. A loss with
    /// no traffic is seen at the next call, not before.
    pub(crate) async fn ready(&self) {
        let mut rx = self.ready.subscribe();
        // The sender lives in `self`, so the channel cannot close under us.
        let _ = rx.wait_for(|connected| *connected).await;
    }

    /// A bounded command's outcome on `link`, as a fault class. Every call
    /// that took a link hands its reply here, so this is the one place that
    /// keeps the slot and the `connected` gauge true (see [`judge`]):
    /// - a reply, an error reply too, sets the gauge to 1 and clears the
    ///   stall count;
    /// - a response timeout sets the gauge to 0 and counts a stall;
    ///   [`STALL_LIMIT`] in a row mark the connection down;
    /// - a lost connection marks it down.
    ///
    /// An outcome of an earlier connection, or the outer bound expiring,
    /// changes neither. The caller still warns with [`Shared::fault`].
    pub(crate) fn outcome<T>(
        &self,
        link: &Link,
        reply: Result<redis::RedisResult<T>, Elapsed>,
    ) -> Result<T, CacheFault> {
        let e = match reply {
            Ok(Ok(value)) => {
                self.seen(link, Seen::Reply);
                return Ok(value);
            }
            Ok(Err(e)) => e,
            // The outer bound: the caller's budget, not the connection's
            // health, so it is neither a stall nor a gauge change.
            Err(_) => return Err(CacheFault::Timeout),
        };
        self.seen(link, judge(&e));
        Err(classify(&e))
    }

    /// Applies what a call saw to the slot, if `link` is still its
    /// connection.
    fn seen(&self, link: &Link, seen: Seen) {
        let mut slot = self.slot();
        if slot.generation != link.generation || slot.conn.is_none() {
            return;
        }
        match seen {
            Seen::Reply => {
                slot.stalls = 0;
                self.metrics.connected(true);
            }
            Seen::Stall => {
                slot.stalls += 1;
                self.metrics.connected(false);
                if slot.stalls >= STALL_LIMIT {
                    self.mark_down(&mut slot);
                }
            }
            Seen::Lost => self.mark_down(&mut slot),
        }
    }

    /// Empties the slot and wakes the warm-up. Calls answer `NotConnected`
    /// from now until the next connect; calls already sent on the connection
    /// finish on their own.
    fn mark_down(&self, slot: &mut Slot) {
        slot.conn = None;
        self.metrics.connected(false);
        self.ready.send_replace(false);
    }

    /// Records a call's fault: warns of it (see [`Shared::warn`]). It never
    /// sets the `connected` gauge: only [`Shared::outcome`] and the warm-up
    /// do, each for the connection it holds, so a late or caller-bound fault
    /// cannot drop the gauge of a connection that is up.
    pub(crate) fn fault(&self, op: &'static str, fault: CacheFault) {
        self.warn(op, fault);
    }

    /// Warns of a fault. At most one warning per
    /// [`WARN_INTERVAL`] names the namespace, the operation and the class.
    pub(crate) fn warn(&self, op: &'static str, fault: CacheFault) {
        let now = Instant::now();
        let due = {
            let mut last = self
                .last_warning
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let due = last.is_none_or(|at| now.duration_since(at) >= WARN_INTERVAL);
            if due {
                *last = Some(now);
            }
            due
        };
        if due {
            tracing::warn!(
                namespace = %self.ns,
                op,
                fault = %fault,
                "the cache faulted; callers compute or read their source (fail open). \
                 Further faults on this cache are not logged for 60 s"
            );
        }
    }

    /// One connect attempt. A plain multiplexed connection: it never
    /// redials, so nothing but the warm-up does.
    async fn connect(&self) -> Result<(), CacheFault> {
        let client = self.client.as_ref().map_err(|fault| *fault)?;
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(CONNECT_BUDGET))
            .set_response_timeout(Some(self.response_timeout));
        let conn = client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .map_err(|e| classify(&e))?;
        let mut slot = self.slot();
        slot.generation += 1;
        slot.conn = Some(conn);
        slot.stalls = 0;
        self.metrics.connected(true);
        self.ready.send_replace(true);
        Ok(())
    }
}

/// The client, with TLS when the hop names it: `rediss://<host>:6380`, the
/// CA bundle as the only trust anchors, and the client leaf. TLS on never
/// falls back to cleartext: the scheme and the certificates are decided from
/// the same `valkey.tls()` (ADR-0514's rule).
fn client(valkey: &ValkeyConfig) -> Result<redis::Client, CacheFault> {
    let addr = valkey.addr();
    let url = match valkey.tls() {
        None => format!("redis://{addr}"),
        Some(_) => {
            // The host half only: the port of the address is the plaintext
            // listener, never dialled under TLS.
            let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
            format!("rediss://{host}:{TLS_PORT}")
        }
    };
    let info = url.into_connection_info().map_err(|e| classify(&e))?;
    let info = match valkey.password() {
        Some(password) => {
            let settings = info
                .redis_settings()
                .clone()
                .set_password(password.expose());
            info.set_redis_settings(settings)
        }
        None => info,
    };
    match valkey.tls() {
        None => redis::Client::open(info),
        // The crypto provider is the process default; `Cache::new` installs
        // `ring` before this runs, unless the consumer installed one first.
        Some(tls) => redis::Client::build_with_tls(info, tls.material().certificates()),
    }
    .map_err(|e| classify(&e))
}

/// The background warm-up, for the life of the `Cache`: dials until
/// connected, then waits until a call marks the connection down, then dials
/// again. The only code that dials. A failed attempt waits [`RETRY`], or
/// [`REFUSED_RETRY`] after a credential refusal, before the next (ADR-0893);
/// a redial after a loss starts no sooner than [`RETRY`] after the attempt
/// that made the lost connection, so at most one dial starts per [`RETRY`].
/// Holds the state weakly, so a dropped `Cache` ends it (the `Cache` also
/// aborts it on drop).
pub(crate) async fn warm(shared: Weak<Shared>) {
    let mut next = tokio::time::Instant::now();
    loop {
        tokio::time::sleep_until(next).await;
        let Some(state) = shared.upgrade() else {
            return;
        };
        let started = tokio::time::Instant::now();
        match state.connect().await {
            Ok(()) => {
                next = started + RETRY;
                let mut down = state.ready.subscribe();
                drop(state);
                // Err: the state, and with it the sender, is gone.
                if down.wait_for(|connected| !*connected).await.is_err() {
                    return;
                }
            }
            Err(fault) => {
                // The slot is empty while the warm-up dials.
                state.metrics.connected(false);
                state.fault("connect", fault);
                next = tokio::time::Instant::now() + retry_after(fault);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{classify, judge, retry_after, CacheFault, Seen, REFUSED_RETRY, RETRY};

    #[test]
    fn an_error_reply_is_a_reply_and_only_io_is_a_loss() {
        let wrongtype = redis::make_extension_error("WRONGTYPE".to_owned(), None);
        assert_eq!(wrongtype.kind(), redis::ErrorKind::Extension);
        assert_eq!(judge(&wrongtype), Seen::Reply);
        let parse = redis::RedisError::from((redis::ErrorKind::Parse, "not an integer"));
        assert_eq!(judge(&parse), Seen::Reply);
        let io = |kind| redis::RedisError::from(std::io::Error::from(kind));
        assert_eq!(judge(&io(std::io::ErrorKind::TimedOut)), Seen::Stall);
        assert_eq!(judge(&io(std::io::ErrorKind::BrokenPipe)), Seen::Lost);
        assert_eq!(judge(&io(std::io::ErrorKind::ConnectionReset)), Seen::Lost);
    }

    #[test]
    fn an_invalid_client_config_is_a_tls_fault() {
        let e = redis::RedisError::from((
            redis::ErrorKind::InvalidClientConfig,
            "Unable to build client with TLS parameters provided.",
        ));
        assert_eq!(classify(&e), CacheFault::Tls);
    }

    #[test]
    fn a_rustls_error_inside_an_io_error_is_a_tls_fault() {
        let io = std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            rustls::Error::InvalidCertificate(rustls::CertificateError::UnknownIssuer),
        );
        assert_eq!(classify(&redis::RedisError::from(io)), CacheFault::Tls);
        let plain = std::io::Error::new(std::io::ErrorKind::BrokenPipe, "gone");
        assert_eq!(classify(&redis::RedisError::from(plain)), CacheFault::Io);
    }

    #[test]
    fn a_refused_credential_backs_off_longer_than_an_outage() {
        assert_eq!(retry_after(CacheFault::Refused), RETRY);
        assert_eq!(retry_after(CacheFault::Authentication), REFUSED_RETRY);
        assert!(REFUSED_RETRY > RETRY);
    }
}
