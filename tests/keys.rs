//! C1: names and the key builder. Pure functions, no network.

use yadgar_cache::{KeyBuilder, Kind, Namespace};

const NAMESPACE_RULE: &str = "[a-z][a-z0-9]{0,31}";
const KIND_RULE: &str = "[a-z][a-z0-9_]{0,31}";

fn ns(s: &str) -> Namespace {
    Namespace::new(s).expect("valid namespace")
}

fn kind(s: &str) -> Kind {
    Kind::new(s).expect("valid kind")
}

#[test]
fn namespace_accepts_lowercase_alphanumerics() {
    for good in ["tag", "rank", "tagdb", "a", &"a".repeat(32)] {
        let n = Namespace::new(good).expect(good);
        assert_eq!(n.as_str(), good);
    }
}

#[test]
fn namespace_refuses_and_names_the_rule() {
    let too_long = "a".repeat(33);
    for bad in [
        "",
        "Tag",
        "tag-db",
        "9tag",
        "tag_db",
        "tagé",
        "été",
        too_long.as_str(),
    ] {
        let err = Namespace::new(bad).expect_err(bad).to_string();
        assert!(err.contains(NAMESPACE_RULE), "{bad:?}: {err}");
    }
}

#[test]
fn kind_accepts_underscore() {
    for good in [
        "score",
        "vector",
        "generate",
        "batch_get_tags",
        &"a".repeat(32),
    ] {
        let k = Kind::new(good).expect(good);
        assert_eq!(k.as_str(), good);
    }
}

#[test]
fn kind_refuses_and_names_the_rule() {
    let too_long = "a".repeat(33);
    for bad in [
        "",
        "Score",
        "batch-get",
        "9score",
        "_score",
        too_long.as_str(),
    ] {
        let err = Kind::new(bad).expect_err(bad).to_string();
        assert!(err.contains(KIND_RULE), "{bad:?}: {err}");
    }
}

#[test]
fn length_prefixing_separates_part_boundaries() {
    let (tag, batch) = (ns("tag"), kind("batch_get_tags"));
    let a = KeyBuilder::new(&tag, &batch)
        .part(b"a")
        .part(b"bc")
        .finish();
    let b = KeyBuilder::new(&tag, &batch)
        .part(b"ab")
        .part(b"c")
        .finish();
    assert_ne!(a, b);
}

#[test]
fn key_shape_is_prefix_and_64_lowercase_hex() {
    let key = KeyBuilder::new(&ns("rank"), &kind("score"))
        .part(b"digest")
        .part(b"query")
        .finish();
    let rendered = key.as_str();
    let hex = rendered.strip_prefix("yc1:rank:score:").expect(rendered);
    assert_eq!(hex.len(), 64, "{rendered}");
    assert!(
        hex.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "{rendered}"
    );
    assert_eq!(key.to_string(), rendered);
}

#[test]
fn no_part_appears_in_clear() {
    // 32 printable uppercase bytes. A rendered key holds only lowercase,
    // digits, '_' and ':', so only a leak of the part could place them there.
    let part: Vec<u8> = (0..32u8).map(|i| b'G' + (i % 20)).collect();
    let key = KeyBuilder::new(&ns("tag"), &kind("batch_get_tags"))
        .part(&part)
        .finish();
    let rendered = key.as_str().as_bytes();
    assert!(!rendered.windows(part.len()).any(|w| w == part.as_slice()));
    // Not even a 4-byte run of the part survives.
    assert!(!part
        .windows(4)
        .any(|run| rendered.windows(4).any(|w| w == run)));
}

#[test]
fn pinned_known_answer() {
    // SHA-256 over 00 00 00 00 00 00 00 03 0a 01 78 00 00 00 00 00 00 00 01 6d.
    // llm L5 reuses this construction and this answer.
    let key = KeyBuilder::new(&ns("llm"), &kind("generate"))
        .part(&[0x0a, 0x01, 0x78])
        .part(b"m")
        .finish();
    assert_eq!(
        key.as_str(),
        "yc1:llm:generate:2abb51ab0d228d30fa120373fd28c5ba58aa0f1b14e558a38ecb6b13169be847"
    );
}

#[test]
fn same_parts_same_key_and_namespace_kind_separate() {
    let build = |n: &str, k: &str| KeyBuilder::new(&ns(n), &kind(k)).part(b"x").finish();
    assert_eq!(build("tag", "a"), build("tag", "a"));
    let (a, b, c) = (build("tag", "a"), build("tag", "b"), build("rank", "a"));
    assert_ne!(a, b);
    assert_ne!(a, c);
}
