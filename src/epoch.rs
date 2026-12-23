//! Epochs (ADR-1800, ADR-1811): a named Valkey key `yc1:<ns>:epoch:<name>`
//! whose value is an opaque 16-byte random token, never a counter.
//!
//! Every entry written at an epoch stores the token it was read under. A read
//! fetches the epoch and the entries in one `MGET` and serves an entry only
//! when its token equals the current one. A bump writes a fresh token. A lost
//! epoch key (evicted under `allkeys-lru`, or a Valkey restart) is replaced
//! by a fresh token that matches no entry ever written, so eviction costs
//! misses and never makes an old entry valid again.

use std::fmt;
use std::time::{Duration, Instant};

use crate::cache::{Lookup, Values};
use crate::connection::{classify, CacheFault, Shared};
use crate::envelope::{self, TOKEN_LEN};
use crate::key::{check_name, NameError, KEY_PREFIX};
use crate::metrics::Op;

/// The name of an epoch inside a namespace, such as `vocab`. Charset
/// `[a-z][a-z0-9_]{0,31}`, as [`crate::Kind`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Epoch(String);

impl Epoch {
    pub fn new(s: &str) -> Result<Self, NameError> {
        check_name("epoch", "[a-z][a-z0-9_]{0,31}", s, |b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'
        })
        .map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// `yc1:<ns>:epoch:<name>`. No entry key collides with it: an entry key
    /// ends in 64 hex characters, and an epoch name has at most 32.
    pub(crate) fn key(&self, ns: &str) -> String {
        format!("{KEY_PREFIX}:{ns}:epoch:{}", self.0)
    }
}

/// The token an epoch held when a read saw it. Only a read makes one, so a
/// consumer can only write at a token it read (the race rule in the plan's
/// "Epochs" section): data fetched after the read, written at its token, is
/// `Stale` once a later bump has moved the epoch on.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct EpochToken([u8; TOKEN_LEN]);

impl EpochToken {
    /// The token's bytes, as stored in the epoch key and in each entry.
    pub fn as_bytes(&self) -> &[u8; TOKEN_LEN] {
        &self.0
    }

    /// A token from the stored value, when it has the token's length.
    pub(crate) fn from_stored(value: &[u8]) -> Option<Self> {
        value.try_into().ok().map(Self)
    }

    /// A fresh random token. A failing random source is a fault, never a
    /// guessable token.
    pub(crate) fn fresh() -> Result<Self, CacheFault> {
        let mut bytes = [0u8; TOKEN_LEN];
        getrandom::fill(&mut bytes).map_err(|_| CacheFault::Random)?;
        Ok(Self(bytes))
    }
}

/// The token is opaque: its bytes never reach a log line.
impl fmt::Debug for EpochToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EpochToken(..)")
    }
}

/// An epoch read serves only entries written at the current token: another
/// token is `Stale`, a plain entry a `Miss`, and a value that does not
/// decode an `Error`.
fn decode_at(value: Option<&[u8]>, current: &EpochToken) -> Lookup {
    let Some(value) = value else {
        return Lookup::Miss;
    };
    match envelope::decode(value) {
        Ok(envelope::Decoded {
            epoch: Some(token),
            payload,
        }) if token == current.as_bytes() => Lookup::Hit(payload.to_vec()),
        Ok(envelope::Decoded { epoch: Some(_), .. }) => Lookup::Stale,
        Ok(envelope::Decoded { epoch: None, .. }) => Lookup::Miss,
        Err(_) => Lookup::Error,
    }
}

/// What an epoch `MGET` gave: an answer per key, the token to write at, and
/// whether the answers count as `error` (an absent epoch that could not be
/// minted: the keys are `Miss`, as they are absent, but the cache failed).
pub(crate) struct EpochRead {
    pub(crate) answers: Vec<Lookup>,
    pub(crate) token: Option<EpochToken>,
    pub(crate) count_as_error: bool,
}

/// The answers of an epoch `MGET`: the epoch's value first, then one
/// value per key. Mints an absent epoch.
pub(crate) async fn answers(
    shared: &Shared,
    epoch_key: &str,
    mut values: Values,
    deadline: Instant,
) -> EpochRead {
    let current = values.remove(0);
    let n = values.len();
    let Some(current) = current else {
        let token = mint(shared, epoch_key, deadline).await;
        return EpochRead {
            answers: vec![Lookup::Miss; n],
            count_as_error: token.is_none(),
            token,
        };
    };
    match EpochToken::from_stored(&current) {
        Some(token) => EpochRead {
            answers: values
                .iter()
                .map(|v| decode_at(v.as_deref(), &token))
                .collect(),
            token: Some(token),
            count_as_error: false,
        },
        None => {
            // Valkey answered; the value is not a token. Not a hop fault.
            shared.warn("epoch", CacheFault::Reply);
            EpochRead {
                answers: vec![Lookup::Error; n],
                token: None,
                count_as_error: false,
            }
        }
    }
}

/// Creates an absent epoch, or adopts the token a racing minter (or a bump)
/// set first. `None` on a fault: the caller then has no token to write at.
async fn mint(shared: &Shared, epoch_key: &str, deadline: Instant) -> Option<EpochToken> {
    match try_mint(shared, epoch_key, deadline).await {
        Ok((fresh, None)) => {
            shared.reached();
            Some(fresh)
        }
        Ok((_, Some(stored))) => {
            shared.reached();
            let token = EpochToken::from_stored(&stored);
            if token.is_none() {
                shared.warn("epoch", CacheFault::Reply);
            }
            token
        }
        Err(fault) => {
            shared.fault("epoch", fault);
            None
        }
    }
}

/// `SET <epoch key> <fresh token> NX GET`: the fresh token, and nil when it
/// won, else the value already there.
async fn try_mint(
    shared: &Shared,
    epoch_key: &str,
    deadline: Instant,
) -> Result<(EpochToken, Option<Vec<u8>>), CacheFault> {
    let fresh = EpochToken::fresh()?;
    let limit = deadline.saturating_duration_since(Instant::now());
    if limit.is_zero() {
        return Err(CacheFault::Timeout);
    }
    let mut conn = shared.conn().ok_or(CacheFault::NotConnected)?;
    let mut cmd = redis::cmd("SET");
    cmd.arg(epoch_key)
        .arg(fresh.as_bytes().as_slice())
        .arg("NX")
        .arg("GET");
    let start = Instant::now();
    let reply = tokio::time::timeout(limit, cmd.query_async::<Option<Vec<u8>>>(&mut conn)).await;
    shared.metrics.call(Op::Epoch, start.elapsed());
    Ok((fresh, settle(reply)?))
}

/// `SET <epoch key> <fresh token>`, with no TTL: losing the key is safe.
pub(crate) async fn bump(
    shared: &Shared,
    epoch_key: &str,
    limit: Duration,
) -> Result<(), CacheFault> {
    let fresh = EpochToken::fresh()?;
    let mut conn = shared.conn().ok_or(CacheFault::NotConnected)?;
    let mut cmd = redis::cmd("SET");
    cmd.arg(epoch_key).arg(fresh.as_bytes().as_slice());
    let start = Instant::now();
    let reply = tokio::time::timeout(limit, cmd.query_async::<()>(&mut conn)).await;
    shared.metrics.call(Op::Bump, start.elapsed());
    settle(reply)
}

/// A bounded command's reply as a fault class.
fn settle<T>(
    reply: Result<redis::RedisResult<T>, tokio::time::error::Elapsed>,
) -> Result<T, CacheFault> {
    match reply {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(e)) => Err(classify(&e)),
        Err(_) => Err(CacheFault::Timeout),
    }
}

#[cfg(test)]
mod tests {
    use super::{decode_at, Epoch, EpochToken};
    use crate::cache::Lookup;
    use crate::envelope::{self, VERSION};

    /// An envelope with a token of any length, as no writer of this library
    /// makes one.
    fn crafted(token: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut value = vec![VERSION, u8::try_from(token.len()).expect("short token")];
        value.extend_from_slice(token);
        value.extend_from_slice(payload);
        value
    }

    #[test]
    fn only_the_exact_token_hits() {
        let t = EpochToken::fresh().expect("random");
        let at_t = envelope::encode(Some(t.as_bytes()), b"P");
        assert_eq!(decode_at(Some(&at_t), &t), Lookup::Hit(b"P".to_vec()));

        let mut other_suffix = *t.as_bytes();
        other_suffix[15] ^= 0xff;
        let same_prefix = crafted(&other_suffix, b"P");
        assert_eq!(decode_at(Some(&same_prefix), &t), Lookup::Stale);

        let first_byte = crafted(&t.as_bytes()[..1], b"P");
        assert_eq!(decode_at(Some(&first_byte), &t), Lookup::Stale);

        let longer = crafted(&[t.as_bytes().as_slice(), b"x"].concat(), b"P");
        assert_eq!(decode_at(Some(&longer), &t), Lookup::Stale);

        let plain = envelope::encode(None, b"P");
        assert_eq!(decode_at(Some(&plain), &t), Lookup::Miss);
        assert_eq!(decode_at(None, &t), Lookup::Miss);
        assert_eq!(decode_at(Some(&[0x02, 0]), &t), Lookup::Error);
    }

    #[test]
    fn fresh_tokens_differ() {
        let a = EpochToken::fresh().expect("random");
        let b = EpochToken::fresh().expect("random");
        assert_ne!(a, b);
    }

    #[test]
    fn a_stored_value_of_another_length_is_no_token() {
        assert!(EpochToken::from_stored(&[0; 16]).is_some());
        assert!(EpochToken::from_stored(&[0; 15]).is_none());
        assert!(EpochToken::from_stored(&[0; 17]).is_none());
        assert!(EpochToken::from_stored(&[0; 32]).is_none());
        assert!(EpochToken::from_stored(b"1").is_none());
    }

    #[test]
    fn the_epoch_key_names_the_namespace_and_the_epoch() {
        let vocab = Epoch::new("vocab").expect("epoch");
        assert_eq!(vocab.key("tag"), "yc1:tag:epoch:vocab");
    }

    #[test]
    fn a_token_never_prints_its_bytes() {
        let t = EpochToken::fresh().expect("random");
        assert_eq!(format!("{t:?}"), "EpochToken(..)");
    }
}
