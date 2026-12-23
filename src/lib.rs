//! yadgar-cache: the D19 cache library.
//!
//! Keys, budgets, epochs and metrics over the shared Valkey (D17, D19, D21).
//! This release holds the pure parts: names and the key builder, the entry
//! envelope, and the configuration parse. It opens no network connection;
//! the client arrives in a later stage.

pub mod config;
pub mod envelope;
pub mod key;

pub use config::{CacheSettings, ConfigError, Password, TlsFiles, ValkeyConfig};
pub use key::{Key, KeyBuilder, Kind, NameError, Namespace};
