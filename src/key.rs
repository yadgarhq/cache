//! Names and keys. The key builder is the only way to make a [`Key`], so no
//! clear text from any part ever reaches Valkey.

use std::fmt;

use sha2::{Digest, Sha256};

/// The prefix of every key this library writes. The `1` versions the key
/// construction below.
pub(crate) const KEY_PREFIX: &str = "yc1";

/// Names have at most this many characters.
const MAX_NAME_LEN: usize = 32;

/// A name that breaks its charset rule. The message names the rule.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{what} {value:?} is invalid: it must match {rule}")]
pub struct NameError {
    what: &'static str,
    value: String,
    rule: &'static str,
}

/// Checks `[a-z][<rest>]{0,31}`, where `rest` says which later bytes pass.
pub(crate) fn check_name(
    what: &'static str,
    rule: &'static str,
    value: &str,
    rest: fn(u8) -> bool,
) -> Result<String, NameError> {
    let bytes = value.as_bytes();
    let ok = matches!(bytes.first(), Some(b) if b.is_ascii_lowercase())
        && bytes.len() <= MAX_NAME_LEN
        && bytes[1..].iter().all(|&b| rest(b));
    if ok {
        Ok(value.to_owned())
    } else {
        Err(NameError {
            what,
            value: value.to_owned(),
            rule,
        })
    }
}

/// A consumer's keyspace. Charset `[a-z][a-z0-9]{0,31}`: it becomes part of
/// every key and of every metric name (`yadgar_<ns>_cache_*`), so it has no
/// hyphen. A `-db` twin uses its stem without the hyphen: `tagdb`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Namespace(String);

impl Namespace {
    pub fn new(s: &str) -> Result<Self, NameError> {
        check_name("namespace", "[a-z][a-z0-9]{0,31}", s, |b| {
            b.is_ascii_lowercase() || b.is_ascii_digit()
        })
        .map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A sub-space inside a namespace, such as `score` or `batch_get_tags`.
/// Charset `[a-z][a-z0-9_]{0,31}`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Kind(String);

impl Kind {
    pub fn new(s: &str) -> Result<Self, NameError> {
        check_name("kind", "[a-z][a-z0-9_]{0,31}", s, |b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'
        })
        .map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A rendered key: `yc1:<ns>:<kind>:<64 lowercase hex>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Key(String);

impl Key {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Builds a [`Key`]: SHA-256 over each part as an 8-byte big-endian length
/// followed by the part's bytes. The length prefix means bytes cannot move
/// across a part boundary without changing the key.
#[derive(Clone)]
pub struct KeyBuilder {
    prefix: String,
    hasher: Sha256,
}

impl KeyBuilder {
    pub fn new(ns: &Namespace, kind: &Kind) -> Self {
        Self {
            prefix: format!("{KEY_PREFIX}:{}:{}:", ns.as_str(), kind.as_str()),
            hasher: Sha256::new(),
        }
    }

    #[must_use]
    pub fn part(mut self, bytes: &[u8]) -> Self {
        // usize is at most 64 bits on every target Rust supports.
        self.hasher.update((bytes.len() as u64).to_be_bytes());
        self.hasher.update(bytes);
        self
    }

    pub fn finish(self) -> Key {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let digest = self.hasher.finalize();
        let mut rendered = self.prefix;
        rendered.reserve(digest.len() * 2);
        for byte in digest.iter() {
            rendered.push(char::from(HEX[usize::from(byte >> 4)]));
            rendered.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        Key(rendered)
    }
}
