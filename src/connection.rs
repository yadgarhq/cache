//! The Valkey hop: the client, the lazily populated connection, the
//! background warm-up, the fault classes and the warning cadence.
//!
//! A call never dials. Only the warm-up task does, so a cold or absent Valkey
//! costs a caller nothing but misses, and boot never waits on it (D68).

use std::sync::{Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::IntoConnectionInfo;
use tokio::sync::{watch, OnceCell};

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
    /// The hop names TLS, and this release has no TLS (it arrives in C3). The
    /// cache never dials, and never falls back to cleartext.
    #[error("tls unsupported in this release")]
    TlsUnsupported,
}

/// Sorts a `redis` error into a fault class. Authentication first: a wrong
/// password fails the handshake, which `redis` also reports as a failed
/// connection (gateway `src/limit/script.rs`, `classify`).
pub(crate) fn classify(e: &redis::RedisError) -> CacheFault {
    if e.kind() == redis::ErrorKind::AuthenticationFailed
        || matches!(e.code(), Some("NOAUTH" | "WRONGPASS" | "NOPERM"))
    {
        CacheFault::Authentication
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

/// The warm-up's wait after a failed attempt.
fn retry_after(fault: CacheFault) -> Duration {
    if fault == CacheFault::Authentication {
        REFUSED_RETRY
    } else {
        RETRY
    }
}

/// The state one `Cache` shares with its warm-up and its write tasks.
#[derive(Debug)]
pub(crate) struct Shared {
    ns: String,
    pub(crate) metrics: Metrics,
    client: Result<redis::Client, CacheFault>,
    conn: OnceCell<ConnectionManager>,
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
            conn: OnceCell::new(),
            ready: watch::Sender::new(false),
            // Two thirds of the caller's budget, so a command fault comes back
            // as its own class and the outer timeout reports only a real stall
            // (gateway's `connect_config`, ledger 1430).
            response_timeout: timeout.mul_f64(2.0 / 3.0), // ADR-0569-EXCEPTION(CC): a fraction of the caller's own budget, not a tuning knob.
            last_warning: Mutex::new(None),
        }
    }

    /// The connection, once the warm-up has made it.
    pub(crate) fn conn(&self) -> Option<ConnectionManager> {
        self.conn.get().cloned()
    }

    /// Resolves once the warm-up has connected.
    pub(crate) async fn ready(&self) {
        let mut rx = self.ready.subscribe();
        // The sender lives in `self`, so the channel cannot close under us.
        let _ = rx.wait_for(|connected| *connected).await;
    }

    /// Records a call that reached Valkey.
    pub(crate) fn reached(&self) {
        self.metrics.connected(true);
    }

    /// Records a fault: the gauge drops to 0, and at most one warning per
    /// [`WARN_INTERVAL`] names the namespace, the operation and the class.
    pub(crate) fn fault(&self, op: &'static str, fault: CacheFault) {
        self.metrics.connected(false);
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

    /// One connect attempt.
    async fn connect(&self) -> Result<(), CacheFault> {
        let client = self.client.as_ref().map_err(|fault| *fault)?;
        let config = ConnectionManagerConfig::new()
            .set_connection_timeout(Some(CONNECT_BUDGET))
            .set_response_timeout(Some(self.response_timeout))
            .set_number_of_retries(0); // ADR-0569-EXCEPTION(CC): no internal backoff; the warm-up owns the retry.
        let manager = client
            .get_connection_manager_with_config(config)
            .await
            .map_err(|e| classify(&e))?;
        // Only the warm-up sets the cell, so it is empty here.
        let _ = self.conn.set(manager);
        self.metrics.connected(true);
        self.ready.send_replace(true);
        Ok(())
    }
}

fn client(valkey: &ValkeyConfig) -> Result<redis::Client, CacheFault> {
    if valkey.tls().is_some() {
        return Err(CacheFault::TlsUnsupported);
    }
    let info = format!("redis://{}", valkey.addr())
        .into_connection_info()
        .map_err(|e| classify(&e))?;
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
    redis::Client::open(info).map_err(|e| classify(&e))
}

/// The background warm-up: dials until connected, every [`RETRY`], or every
/// [`REFUSED_RETRY`] after a credential refusal. Holds the state weakly, so
/// a dropped `Cache` ends it (the `Cache` also aborts it on drop). A client
/// that cannot be built (TLS in this release) is reported once and never
/// dialled.
pub(crate) async fn warm(shared: Weak<Shared>) {
    loop {
        let Some(state) = shared.upgrade() else {
            return;
        };
        let fault = match state.connect().await {
            Ok(()) => return,
            Err(fault) => fault,
        };
        state.fault("connect", fault);
        if fault == CacheFault::TlsUnsupported {
            return;
        }
        drop(state);
        tokio::time::sleep(retry_after(fault)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::{retry_after, CacheFault, REFUSED_RETRY, RETRY};

    #[test]
    fn a_refused_credential_backs_off_longer_than_an_outage() {
        assert_eq!(retry_after(CacheFault::Refused), RETRY);
        assert_eq!(retry_after(CacheFault::Authentication), REFUSED_RETRY);
        assert!(REFUSED_RETRY > RETRY);
    }
}
