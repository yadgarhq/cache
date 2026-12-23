//! C1: per-consumer settings and the Valkey hop configuration. No network.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use yadgar_cache::{CacheSettings, ValkeyConfig};

fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    move |name: &str| map.get(name).cloned()
}

const SETTINGS: [(&str, &str); 4] = [
    ("LLM_CACHE_ENABLED", "1"),
    ("LLM_CACHE_TTL_SECONDS", "3600"),
    ("LLM_CACHE_MAX_ENTRY_BYTES", "131072"),
    ("LLM_CACHE_TIMEOUT_MS", "25"),
];

fn settings_with(name: &str, value: Option<&str>) -> Result<CacheSettings, String> {
    let mut pairs: Vec<(&str, &str)> = SETTINGS
        .iter()
        .copied()
        .filter(|(k, _)| *k != name)
        .collect();
    if let Some(v) = value {
        pairs.push((name, v));
    }
    CacheSettings::from_lookup("LLM", &lookup(&pairs)).map_err(|e| e.to_string())
}

#[test]
fn settings_parse_when_all_four_are_valid() {
    let s = CacheSettings::from_lookup("LLM", &lookup(&SETTINGS)).expect("valid");
    assert!(s.enabled());
    assert_eq!(s.ttl(), Duration::from_secs(3600));
    assert_eq!(s.max_entry_bytes(), 131_072);
    assert_eq!(s.timeout(), Duration::from_millis(25));

    let off = settings_with("LLM_CACHE_ENABLED", Some("0")).expect("valid");
    assert!(!off.enabled());
}

#[test]
fn each_absent_setting_is_named() {
    for (name, _) in SETTINGS {
        let err = settings_with(name, None).expect_err(name);
        assert!(err.contains(name), "{name}: {err}");
    }
}

#[test]
fn enabled_parses_only_one_and_zero() {
    for bad in ["true", "yes", "", "01", " 1"] {
        let err = settings_with("LLM_CACHE_ENABLED", Some(bad)).expect_err(bad);
        assert!(err.contains("LLM_CACHE_ENABLED"), "{bad:?}: {err}");
    }
}

#[test]
fn ranges_are_enforced_and_named() {
    let cases = [
        ("LLM_CACHE_TTL_SECONDS", "0", "1 to 2592000"),
        ("LLM_CACHE_TTL_SECONDS", "2592001", "1 to 2592000"),
        ("LLM_CACHE_MAX_ENTRY_BYTES", "63", "64 to 1048576"),
        ("LLM_CACHE_MAX_ENTRY_BYTES", "1048577", "64 to 1048576"),
        ("LLM_CACHE_TIMEOUT_MS", "0", "1 to 1000"),
        ("LLM_CACHE_TIMEOUT_MS", "1001", "1 to 1000"),
    ];
    for (name, value, range) in cases {
        let err = settings_with(name, Some(value)).expect_err(value);
        assert!(
            err.contains(name) && err.contains(range),
            "{name}={value}: {err}"
        );
    }
    for (name, value) in [
        ("LLM_CACHE_TTL_SECONDS", "1"),
        ("LLM_CACHE_TTL_SECONDS", "2592000"),
        ("LLM_CACHE_MAX_ENTRY_BYTES", "64"),
        ("LLM_CACHE_MAX_ENTRY_BYTES", "1048576"),
        ("LLM_CACHE_TIMEOUT_MS", "1"),
        ("LLM_CACHE_TIMEOUT_MS", "1000"),
    ] {
        settings_with(name, Some(value)).expect(value);
    }
}

#[test]
fn non_integers_are_named() {
    for name in [
        "LLM_CACHE_TTL_SECONDS",
        "LLM_CACHE_MAX_ENTRY_BYTES",
        "LLM_CACHE_TIMEOUT_MS",
    ] {
        for bad in ["", "ten", "-1", "1.5", "+25", " 25"] {
            let err = settings_with(name, Some(bad)).expect_err(bad);
            assert!(err.contains(name), "{name}={bad:?}: {err}");
        }
    }
}

#[test]
fn prefix_selects_the_variables() {
    let pairs = [
        ("TAG_CACHE_ENABLED", "0"),
        ("TAG_CACHE_TTL_SECONDS", "60"),
        ("TAG_CACHE_MAX_ENTRY_BYTES", "16384"),
        ("TAG_CACHE_TIMEOUT_MS", "25"),
    ];
    CacheSettings::from_lookup("TAG", &lookup(&pairs)).expect("TAG prefix");
    let err = CacheSettings::from_lookup("RANK", &lookup(&pairs)).expect_err("RANK prefix");
    assert!(err.to_string().contains("RANK_CACHE_ENABLED"), "{err}");
}

// ---- the Valkey hop ----

fn scratch(name: &str, content: &[u8]) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("config-tests");
    std::fs::create_dir_all(&dir).expect("scratch dir");
    let path = dir.join(name);
    std::fs::write(&path, content).expect("scratch file");
    path
}

fn valkey(pairs: &[(&str, &str)]) -> Result<ValkeyConfig, String> {
    ValkeyConfig::from_lookup(&lookup(pairs)).map_err(|e| e.to_string())
}

const ADDR: (&str, &str) = ("YADGAR_VALKEY_ADDR", "valkey.yadgar:6379");

#[test]
fn plaintext_minimal_config_parses() {
    let c = valkey(&[ADDR, ("VALKEY_TLS_ENABLED", "0")]).expect("valid");
    assert_eq!(c.addr(), "valkey.yadgar:6379");
    assert!(c.tls().is_none());
    assert!(c.password().is_none());
    assert!(c.watched_files().is_empty());
}

#[test]
fn addr_is_required_and_shaped() {
    let err = valkey(&[("VALKEY_TLS_ENABLED", "0")]).expect_err("no addr");
    assert!(err.contains("YADGAR_VALKEY_ADDR"), "{err}");
    for bad in [
        "",
        "valkey",
        ":6379",
        "valkey:",
        "valkey:port",
        "valkey:70000",
        "valkey:+6379",
        "valkey:-1",
    ] {
        let err =
            valkey(&[("YADGAR_VALKEY_ADDR", bad), ("VALKEY_TLS_ENABLED", "0")]).expect_err(bad);
        assert!(err.contains("YADGAR_VALKEY_ADDR"), "{bad:?}: {err}");
    }
}

#[test]
fn addr_refuses_urls_and_never_echoes_the_value() {
    for bad in [
        "rediss://user:hunter2@valkey:6380",
        "redis://valkey:6379",
        "user:hunter2@valkey:6380",
        ":hunter2@valkey:6380",
        "valkey/hunter2:6379",
        "val key:6379",
        "valkey\t:6379",
    ] {
        let err =
            valkey(&[("YADGAR_VALKEY_ADDR", bad), ("VALKEY_TLS_ENABLED", "0")]).expect_err(bad);
        assert!(err.contains("YADGAR_VALKEY_ADDR"), "{bad:?}: {err}");
        assert!(!err.contains("hunter2"), "{bad:?}: {err}");
        assert!(!err.contains(bad), "{bad:?}: {err}");
    }
    // A valid address carries no secret, and Debug shows nothing else.
    let c = valkey(&[ADDR, ("VALKEY_TLS_ENABLED", "0")]).expect("valid");
    assert!(!format!("{c:?}").contains('@'));
}

#[test]
fn tls_enabled_is_required_and_strict() {
    let err = valkey(&[ADDR]).expect_err("absent");
    assert!(err.contains("VALKEY_TLS_ENABLED"), "{err}");
    for bad in ["true", "", "yes"] {
        let err = valkey(&[ADDR, ("VALKEY_TLS_ENABLED", bad)]).expect_err(bad);
        assert!(err.contains("VALKEY_TLS_ENABLED"), "{bad:?}: {err}");
    }
}

#[test]
fn tls_on_needs_a_ca_file() {
    let err = valkey(&[ADDR, ("VALKEY_TLS_ENABLED", "1")]).expect_err("no CA");
    assert!(err.contains("VALKEY_TLS_CA_FILE"), "{err}");
    let err = valkey(&[
        ADDR,
        ("VALKEY_TLS_ENABLED", "1"),
        ("VALKEY_TLS_CA_FILE", ""),
    ])
    .expect_err("empty CA");
    assert!(err.contains("VALKEY_TLS_CA_FILE"), "{err}");
}

#[test]
fn client_pair_is_both_or_neither() {
    let base = [
        ADDR,
        ("VALKEY_TLS_ENABLED", "1"),
        ("VALKEY_TLS_CA_FILE", "/ca.pem"),
    ];
    let mut only_cert = base.to_vec();
    only_cert.push(("VALKEY_TLS_CLIENT_CERT_FILE", "/tls.crt"));
    let err = valkey(&only_cert).expect_err("cert only");
    assert!(err.contains("VALKEY_TLS_CLIENT_KEY_FILE"), "{err}");

    let mut only_key = base.to_vec();
    only_key.push(("VALKEY_TLS_CLIENT_KEY_FILE", "/tls.key"));
    let err = valkey(&only_key).expect_err("key only");
    assert!(err.contains("VALKEY_TLS_CLIENT_CERT_FILE"), "{err}");

    let neither = valkey(&base).expect("neither");
    let tls = neither.tls().expect("tls on");
    assert_eq!(tls.ca(), Path::new("/ca.pem"));
    assert!(tls.client_certificate().is_none() && tls.client_key().is_none());
}

#[test]
fn tls_domain_is_refused() {
    let err = valkey(&[
        ADDR,
        ("VALKEY_TLS_ENABLED", "1"),
        ("VALKEY_TLS_CA_FILE", "/ca.pem"),
        ("VALKEY_TLS_DOMAIN", "valkey.example"),
    ])
    .expect_err("domain");
    assert!(err.contains("VALKEY_TLS_DOMAIN"), "{err}");
    let err = valkey(&[
        ADDR,
        ("VALKEY_TLS_ENABLED", "0"),
        ("VALKEY_TLS_DOMAIN", "valkey.example"),
    ])
    .expect_err("domain with TLS off");
    assert!(err.contains("VALKEY_TLS_DOMAIN"), "{err}");
}

#[test]
fn bad_password_files_name_the_variable_and_path_but_no_content() {
    let empty = scratch("password-empty", b"");
    let newline = scratch("password-newline", b"\n");
    let missing = Path::new(env!("CARGO_TARGET_TMPDIR")).join("config-tests/password-missing");
    for path in [&empty, &newline, &missing] {
        let p = path.to_str().expect("utf-8 path");
        let err = valkey(&[
            ADDR,
            ("VALKEY_TLS_ENABLED", "0"),
            ("YADGAR_VALKEY_PASSWORD_FILE", p),
        ])
        .expect_err(p);
        assert!(err.contains("YADGAR_VALKEY_PASSWORD_FILE"), "{err}");
        assert!(err.contains(p), "{err}");
    }

    // Content that the file holds never reaches the message, even when the
    // file is refused for another reason (not UTF-8).
    let secret = scratch("password-not-utf8", b"hunter2\xff\n");
    let p = secret.to_str().expect("utf-8 path");
    let err = valkey(&[
        ADDR,
        ("VALKEY_TLS_ENABLED", "0"),
        ("YADGAR_VALKEY_PASSWORD_FILE", p),
    ])
    .expect_err("not utf-8");
    assert!(
        err.contains("YADGAR_VALKEY_PASSWORD_FILE") && err.contains(p),
        "{err}"
    );
    assert!(!err.contains("hunter2"), "{err}");
}

#[test]
fn empty_password_variable_means_no_password() {
    let c = valkey(&[
        ADDR,
        ("VALKEY_TLS_ENABLED", "0"),
        ("YADGAR_VALKEY_PASSWORD_FILE", ""),
    ])
    .expect("valid");
    assert!(c.password().is_none());
    assert!(c.watched_files().is_empty());
}

#[test]
fn password_trims_trailing_line_endings_as_gateway() {
    for (name, content, want) in [
        ("password-crlf", &b"s3cret\r\n"[..], "s3cret"),
        ("password-lf", &b"s3cret\n"[..], "s3cret"),
        ("password-bare", &b"s3cret"[..], "s3cret"),
        ("password-two-lf", &b"s3cret\n\n"[..], "s3cret"),
        ("password-cr", &b"s3cret\r"[..], "s3cret"),
        ("password-crlf-crlf", &b"s3cret\r\n\r\n"[..], "s3cret"),
        ("password-inner", &b"s3c\nret\n"[..], "s3c\nret"),
        ("password-specials", &b"p@ss/w#rd\n"[..], "p@ss/w#rd"),
    ] {
        let path = scratch(name, content);
        let c = valkey(&[
            ADDR,
            ("VALKEY_TLS_ENABLED", "0"),
            (
                "YADGAR_VALKEY_PASSWORD_FILE",
                path.to_str().expect("utf-8 path"),
            ),
        ])
        .expect(name);
        let password = c.password().expect("password set");
        assert_eq!(password.expose(), want, "{name}");
        assert!(!format!("{password:?}").contains("s3cret"), "Debug redacts");
        assert!(!format!("{c:?}").contains("s3cret"), "config Debug redacts");
    }
}

#[test]
fn watched_files_lists_ca_cert_key_password_in_order() {
    let password = scratch("password-watched", b"s3cret\n");
    let p = password.to_str().expect("utf-8 path");
    let c = valkey(&[
        ADDR,
        ("VALKEY_TLS_ENABLED", "1"),
        ("VALKEY_TLS_CA_FILE", "/tls/ca.crt"),
        ("VALKEY_TLS_CLIENT_CERT_FILE", "/tls/tls.crt"),
        ("VALKEY_TLS_CLIENT_KEY_FILE", "/tls/tls.key"),
        ("YADGAR_VALKEY_PASSWORD_FILE", p),
    ])
    .expect("valid");
    assert_eq!(
        c.watched_files(),
        vec![
            Path::new("/tls/ca.crt"),
            Path::new("/tls/tls.crt"),
            Path::new("/tls/tls.key"),
            password.as_path(),
        ]
    );
}

#[test]
fn tls_off_ignores_tls_files() {
    let c = valkey(&[
        ADDR,
        ("VALKEY_TLS_ENABLED", "0"),
        ("VALKEY_TLS_CA_FILE", "/tls/ca.crt"),
    ])
    .expect("valid");
    assert!(c.tls().is_none());
    assert!(c.watched_files().is_empty());
}

#[test]
fn tls_values_are_trimmed_as_gateway() {
    let c = valkey(&[
        ADDR,
        ("VALKEY_TLS_ENABLED", " 1\n"),
        ("VALKEY_TLS_CA_FILE", " /tls/ca.crt "),
        ("VALKEY_TLS_CLIENT_CERT_FILE", "/tls/tls.crt\n"),
        ("VALKEY_TLS_CLIENT_KEY_FILE", "\t/tls/tls.key"),
        ("VALKEY_TLS_DOMAIN", "  "),
    ])
    .expect("valid after trimming");
    let tls = c.tls().expect("tls on");
    assert_eq!(tls.ca(), Path::new("/tls/ca.crt"));
    assert_eq!(tls.client_certificate(), Some(Path::new("/tls/tls.crt")));
    assert_eq!(tls.client_key(), Some(Path::new("/tls/tls.key")));

    // Whitespace only is unset: the CA is then missing, by name.
    let err = valkey(&[
        ADDR,
        ("VALKEY_TLS_ENABLED", "1"),
        ("VALKEY_TLS_CA_FILE", "  "),
    ])
    .expect_err("blank CA");
    assert!(err.contains("VALKEY_TLS_CA_FILE"), "{err}");
    let err = valkey(&[ADDR, ("VALKEY_TLS_ENABLED", " ")]).expect_err("blank switch");
    assert!(err.contains("VALKEY_TLS_ENABLED"), "{err}");
}

#[test]
fn empty_tls_domain_is_unset() {
    for value in ["", " "] {
        let c = valkey(&[
            ADDR,
            ("VALKEY_TLS_ENABLED", "1"),
            ("VALKEY_TLS_CA_FILE", "/ca.pem"),
            ("VALKEY_TLS_DOMAIN", value),
        ])
        .expect(value);
        assert!(c.tls().is_some());
    }
}
