//! C3: the hop over mutual TLS against a real Valkey (B-V3, ADR-0852,
//! ADR-0845), not a configuration inspected in-process. See
//! `tests/support/tls.rs` for the container and why each case has its own
//! loopback address.
//!
//! What each case kills: the accepting case kills a missing root, a missing
//! leaf and a `redis://` scheme (the server has no plaintext listener). The
//! wrong-authority case kills any cleartext fallback and an unverified
//! server. The no-leaf case is the one `--tls-auth-clients yes` kills; TLS
//! 1.3 defers the server's verdict to the first application data, so it is
//! measured on calls, not at construction.

mod support;

use std::time::{Duration, Instant};

use support::capture::{captured, lines_with};
use support::tls::{display, hop, Authority, Case};
use yadgar_cache::{Bound, Cache, Lookup, Namespace};

const READY: Duration = Duration::from_secs(20);

async fn ready(cache: &Cache) {
    tokio::time::timeout(READY, cache.ready())
        .await
        .expect("the cache connects over TLS");
}

/// Waits for the warm-up's warning on `ns` and returns it.
async fn warning(ns: &Namespace) -> String {
    let deadline = Instant::now() + READY;
    loop {
        let found = lines_with(&format!("namespace={}", ns.as_str()))
            .into_iter()
            .find(|l| l.contains("WARN") && l.contains("op=\"connect\""));
        if let Some(line) = found {
            return line;
        }
        assert!(Instant::now() < deadline, "no warning for {}", ns.as_str());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The value of the warning's `fault` field, its last field.
fn fault(line: &str) -> &str {
    line.rsplit_once("fault=")
        .map_or("", |(_, value)| value.trim())
}

async fn all_error(cache: &Cache, ns: &Namespace) {
    let keys = support::keys(ns, 3);
    let looked = cache.get_many(&keys, Bound::Timeout).await;
    assert_eq!(looked, vec![Lookup::Error; 3]);
}

#[tokio::test]
async fn the_right_ca_leaf_and_password_round_trip() {
    let case = Case::new();
    let _server = case.start(Some("right-password"));
    let password = case.dir.write("password", b"right-password\n");
    let valkey = hop(&case.vars(&[("YADGAR_VALKEY_PASSWORD_FILE", display(&password))]))
        .expect("the hop parses");
    let ns = support::ns("tlsround");
    let cache = Cache::new(ns.clone(), support::settings(1_000, 1_024), valkey);
    ready(&cache).await;

    let key = support::key(&ns);
    let written = cache
        .put_many(vec![(key.clone(), b"over tls".to_vec())])
        .await;
    assert_eq!(written.ok, 1, "{written:?}");
    assert_eq!(
        cache.get(&key, Bound::Timeout).await,
        Lookup::Hit(b"over tls".to_vec())
    );
}

#[tokio::test]
async fn an_address_naming_the_plaintext_port_dials_6380() {
    // The container listens on 6380 only; the address names 6379.
    let case = Case::new();
    let _server = case.start(None);
    assert!(case.addr().ends_with(":6379"));
    let cache = Cache::new(
        support::ns("tlsport"),
        support::settings(1_000, 1_024),
        hop(&case.vars(&[])).expect("the hop parses"),
    );
    ready(&cache).await;
}

#[test]
fn the_library_selects_ring_and_never_aws_lc() {
    let tree = |args: &[&str]| {
        let out = std::process::Command::new(env!("CARGO"))
            .args(args)
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .output()
            .expect("run cargo tree");
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    };
    let features = tree(&["tree", "--locked", "-e", "features", "-i", "rustls"]);
    assert!(
        features.contains("rustls feature \"ring\""),
        "rustls has the ring provider:\n{features}"
    );
    assert!(!features.contains("aws"), "no aws-lc provider:\n{features}");
    let aws = tree(&["tree", "--locked", "-e", "normal", "-i", "aws-lc-rs"]);
    assert!(
        aws.contains("did not match any packages"),
        "aws-lc-rs is in the tree:\n{aws}"
    );
}

#[tokio::test]
async fn a_ca_that_did_not_sign_the_server_is_a_tls_fault_never_cleartext() {
    captured();
    let case = Case::new();
    let _server = case.start(None);
    let stranger = case
        .dir
        .write("stranger.pem", Authority::new("stranger").pem().as_bytes());
    let valkey = hop(&case.vars(&[("VALKEY_TLS_CA_FILE", display(&stranger))]))
        .expect("a well-formed CA parses");
    let ns = support::ns("tlswrongca");
    let cache = Cache::new(ns.clone(), support::settings(1_000, 1_024), valkey);

    let line = warning(&ns).await;
    assert_eq!(fault(&line), "tls", "names a TLS fault: {line}");
    all_error(&cache, &ns).await;
}

#[tokio::test]
async fn a_server_certificate_naming_another_address_is_a_tls_fault() {
    captured();
    // Signed by the trusted authority, but for a different 127.x address
    // than the one dialled: only hostname verification refuses it.
    let mut other = support::tls::loopback();
    let case = loop {
        let case = Case::with_server_name(Some(other));
        if case.ip != other {
            break case;
        }
        other = support::tls::loopback();
    };
    let _server = case.start(None);
    let ns = support::ns("tlswrongname");
    let cache = Cache::new(
        ns.clone(),
        support::settings(1_000, 1_024),
        hop(&case.vars(&[])).expect("the hop parses"),
    );

    let line = warning(&ns).await;
    assert_eq!(fault(&line), "tls", "names a TLS fault: {line}");
    all_error(&cache, &ns).await;
}

#[tokio::test]
async fn no_client_leaf_against_required_client_auth_is_refused() {
    captured();
    let case = Case::new();
    let _server = case.start(None);
    let mut vars = case.vars(&[]);
    vars.remove("VALKEY_TLS_CLIENT_CERT_FILE");
    vars.remove("VALKEY_TLS_CLIENT_KEY_FILE");
    let ns = support::ns("tlsnoleaf");
    let cache = Cache::new(
        ns.clone(),
        support::settings(1_000, 1_024),
        hop(&vars).expect("no leaf parses"),
    );

    let line = warning(&ns).await;
    assert_eq!(fault(&line), "tls", "names a TLS fault: {line}");
    all_error(&cache, &ns).await;
}

#[test]
fn a_ca_file_with_no_certificate_refuses_the_boot_by_name() {
    let case = Case::new();
    for (name, content) in [
        ("empty.pem", &b""[..]),
        ("text.pem", b"not a certificate\n"),
    ] {
        let ca = case.dir.write(name, content);
        let err = hop(&case.vars(&[("VALKEY_TLS_CA_FILE", display(&ca))]))
            .expect_err("zero trust anchors");
        assert_eq!(err.variable(), "VALKEY_TLS_CA_FILE", "{err}");
        assert!(err.to_string().contains("no PEM certificate"), "{err}");
    }
}

#[tokio::test]
async fn watched_files_are_the_files_read_and_the_bytes_are_read_once() {
    let case = Case::new();
    let _server = case.start(Some("watch-pass"));
    let password = case.dir.write("password", b"watch-pass");
    let valkey = hop(&case.vars(&[("YADGAR_VALKEY_PASSWORD_FILE", display(&password))]))
        .expect("the hop parses");
    assert_eq!(
        valkey.watched_files(),
        vec![
            case.ca.as_path(),
            case.client_cert.as_path(),
            case.client_key.as_path(),
            password.as_path(),
        ]
    );

    // Every file moves away after the parse: the client still connects, so
    // the bytes were read once, and rotation is the watch set's restart.
    for (i, path) in valkey.watched_files().into_iter().enumerate() {
        std::fs::rename(path, case.dir.path(&format!("moved-{i}"))).expect("move");
    }
    let cache = Cache::new(
        support::ns("tlswatch"),
        support::settings(1_000, 1_024),
        valkey,
    );
    ready(&cache).await;
}
