//! The entry envelope: `[0x01][epoch length: 1 byte][epoch token][payload]`.
//!
//! A plain entry has epoch length 0. An entry written at an epoch carries the
//! epoch's 16-byte token, so a plain read and an epoch read never serve each
//! other's entries. A value that does not decode is never served.

/// The envelope version this library writes and reads.
pub const VERSION: u8 = 0x01;

/// The length of an epoch token.
pub const TOKEN_LEN: usize = 16;

/// The bytes before the epoch token: the version and the epoch length.
const HEADER_LEN: usize = 2;

/// Why a stored value is not an entry this library can serve.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EnvelopeError {
    #[error("envelope version {0:#04x} is not {VERSION:#04x}")]
    Version(u8),
    #[error("envelope is {available} bytes, shorter than the {declared} its header declares")]
    Short { declared: usize, available: usize },
}

/// A decoded entry, borrowing from the stored value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decoded<'a> {
    /// `None` for a plain entry; the stored token for an epoch entry.
    pub epoch: Option<&'a [u8]>,
    pub payload: &'a [u8],
}

/// Wraps `payload` for storage, with the epoch token it was read under, if any.
pub fn encode(epoch: Option<&[u8; TOKEN_LEN]>, payload: &[u8]) -> Vec<u8> {
    let token: &[u8] = epoch.map_or(&[], |t| t.as_slice());
    let mut value = Vec::with_capacity(HEADER_LEN + token.len() + payload.len());
    value.push(VERSION);
    // TOKEN_LEN is 16, so the length always fits in the one length byte.
    value.push(if token.is_empty() { 0 } else { TOKEN_LEN as u8 });
    value.extend_from_slice(token);
    value.extend_from_slice(payload);
    value
}

/// Reads a stored value back. Fails on a wrong version byte or a value
/// shorter than its header declares.
pub fn decode(value: &[u8]) -> Result<Decoded<'_>, EnvelopeError> {
    let [version, epoch_len, rest @ ..] = value else {
        return Err(EnvelopeError::Short {
            declared: HEADER_LEN,
            available: value.len(),
        });
    };
    if *version != VERSION {
        return Err(EnvelopeError::Version(*version));
    }
    let epoch_len = usize::from(*epoch_len);
    if rest.len() < epoch_len {
        return Err(EnvelopeError::Short {
            declared: HEADER_LEN + epoch_len,
            available: value.len(),
        });
    }
    let (token, payload) = rest.split_at(epoch_len);
    Ok(Decoded {
        epoch: (!token.is_empty()).then_some(token),
        payload,
    })
}
