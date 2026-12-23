//! yadgar-cache: the D19 cache library.
//!
//! Keys, budgets, epochs and metrics over the shared Valkey (D17, D19, D21).
//! This release holds names and the key builder, the entry envelope, the
//! configuration parse, and the client: batch reads and writes, each bounded
//! in time, with the disabled mode, the fault rule (a fault is a miss or a
//! dropped write, never an error to the caller), the `yadgar_<ns>_cache_*`
//! metrics and the warning cadence. The hop runs in cleartext or over mutual
//! TLS with a password (ADR-0852). Epochs (ADR-1800, ADR-1811) are random
//! 16-byte tokens: an entry written at an epoch serves only while the epoch
//! still holds the token it was read under.

mod cache;
pub mod config;
mod connection;
pub mod envelope;
mod epoch;
pub mod key;
mod metrics;
pub mod tls;

pub use cache::{Bound, Cache, Lookup, WriteOutcome, WriteTicket};
pub use config::{CacheSettings, ConfigError, Password, TlsFiles, ValkeyConfig};
pub use connection::CacheFault;
pub use epoch::{Epoch, EpochToken};
pub use key::{Key, KeyBuilder, Kind, NameError, Namespace};
