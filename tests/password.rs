//! C3: AUTH from `YADGAR_VALKEY_PASSWORD_FILE` over the TLS hop, against a
//! real Valkey with `requirepass` (see `tests/support/tls.rs`).

mod support;

use std::time::{Duration, Instant};

use support::capture::{captured, lines_with};
use support::tls::{display, hop, Case};
use yadgar_cache::{Bound, Cache, Lookup};

#[tokio::test]
async fn a_password_holding_url_delimiters_authenticates() {
    // '@', '/', '#' and ':' each end or split a URL's userinfo: the password
    // reaches AUTH whole only because it never enters the URL.
    let secret = "p@ss/w#rd:x?y%z";
    let case = Case::new();
    let _server = case.start(Some(secret));
    let file = case.dir.write("password", format!("{secret}\n").as_bytes());
    let valkey = hop(&case.vars(&[("YADGAR_VALKEY_PASSWORD_FILE", display(&file))]))
        .expect("the hop parses");
    let ns = support::ns("pwdelims");
    let cache = Cache::new(ns.clone(), support::settings(1_000, 1_024), valkey);
    tokio::time::timeout(Duration::from_secs(20), cache.ready())
        .await
        .expect("AUTH succeeds");

    let key = support::key(&ns);
    let written = cache
        .put_many(vec![(key.clone(), b"authed".to_vec())])
        .await;
    assert_eq!(written.ok, 1, "{written:?}");
    assert_eq!(
        cache.get(&key, Bound::Timeout).await,
        Lookup::Hit(b"authed".to_vec())
    );
}

#[tokio::test]
async fn a_wrong_password_is_an_authentication_fault_and_never_ready() {
    captured();
    let case = Case::new();
    let _server = case.start(Some("the-right-one"));
    let file = case.dir.write("password", b"a-wrong-one\n");
    let valkey = hop(&case.vars(&[("YADGAR_VALKEY_PASSWORD_FILE", display(&file))]))
        .expect("the hop parses");
    let ns = support::ns("pwwrong");
    let cache = Cache::new(ns.clone(), support::settings(1_000, 1_024), valkey);

    let marker = format!("namespace={}", ns.as_str());
    let deadline = Instant::now() + Duration::from_secs(20);
    let line = loop {
        let found = lines_with(&marker)
            .into_iter()
            .find(|l| l.contains("WARN") && l.contains("op=\"connect\""));
        if let Some(line) = found {
            break line;
        }
        assert!(Instant::now() < deadline, "no warm-up warning");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    // `fault` is the warning's last field.
    assert_eq!(
        line.rsplit_once("fault=").map(|(_, value)| value.trim()),
        Some("authentication"),
        "names an authentication fault, not a timeout: {line}"
    );
    assert!(!line.contains("a-wrong-one"), "the password leaked: {line}");

    assert!(
        tokio::time::timeout(Duration::from_secs(2), cache.ready())
            .await
            .is_err(),
        "a refused credential never makes the cache ready"
    );
    let keys = support::keys(&ns, 3);
    assert_eq!(
        cache.get_many(&keys, Bound::Timeout).await,
        vec![Lookup::Error; 3]
    );
}
