//! C1: the entry envelope `[0x01][epoch length][epoch token][payload]`.

use yadgar_cache::envelope::{self, EnvelopeError, TOKEN_LEN, VERSION};

#[test]
fn plain_entry_round_trips() {
    let value = envelope::encode(None, b"payload");
    assert_eq!(value[..2], [VERSION, 0]);
    let decoded = envelope::decode(&value).expect("decodes");
    assert_eq!(decoded.epoch, None);
    assert_eq!(decoded.payload, b"payload");
}

#[test]
fn epoch_entry_round_trips() {
    let token: [u8; TOKEN_LEN] = *b"0123456789abcdef";
    let value = envelope::encode(Some(&token), b"payload");
    assert_eq!(value[..2], [VERSION, 16]);
    let decoded = envelope::decode(&value).expect("decodes");
    assert_eq!(decoded.epoch, Some(&token[..]));
    assert_eq!(decoded.payload, b"payload");
}

#[test]
fn empty_payload_round_trips() {
    let value = envelope::encode(None, b"");
    let decoded = envelope::decode(&value).expect("decodes");
    assert_eq!(decoded.epoch, None);
    assert!(decoded.payload.is_empty());
}

#[test]
fn wrong_version_byte_fails() {
    let mut value = envelope::encode(None, b"p");
    value[0] = 0x02;
    assert_eq!(envelope::decode(&value), Err(EnvelopeError::Version(0x02)));
}

#[test]
fn shorter_than_declared_epoch_fails() {
    let token = [7u8; TOKEN_LEN];
    let value = envelope::encode(Some(&token), b"");
    let cut = &value[..value.len() - 1];
    assert!(matches!(
        envelope::decode(cut),
        Err(EnvelopeError::Short { .. })
    ));
}

#[test]
fn empty_and_headerless_values_fail() {
    assert!(matches!(
        envelope::decode(&[]),
        Err(EnvelopeError::Short { .. })
    ));
    assert!(matches!(
        envelope::decode(&[VERSION]),
        Err(EnvelopeError::Short { .. })
    ));
}
