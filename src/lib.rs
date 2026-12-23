//! yadgar-cache: the D19 cache library.
//!
//! Keys, budgets, epochs and metrics over the shared Valkey (D17, D19, D21).
//! This release holds names and the key builder, the entry envelope, the
//! configuration parse, and the plaintext client: batch reads and writes,
//! each bounded in time, with the disabled mode, the fault rule (a fault is a
//! miss or a dropped write, never an error to the caller), the
//! `yadgar_<ns>_cache_*` metrics and the warning cadence. TLS and epochs
//! arrive in later stages.

mod cache;
pub mod config;
mod connection;
pub mod envelope;
pub mod key;
mod metrics;

pub use cache::{Bound, Cache, Lookup, WriteOutcome, WriteTicket};
pub use config::{CacheSettings, ConfigError, Password, TlsFiles, ValkeyConfig};
pub use connection::CacheFault;
pub use key::{Key, KeyBuilder, Kind, NameError, Namespace};
